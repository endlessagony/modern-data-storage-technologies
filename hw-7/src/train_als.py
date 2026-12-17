"""Task 2: ALS tuning on the validation part, one raw row per run, selection by valid P@10.

Stage 1 trains the full rank x regParam grid at max_iter 10. Stage 2 retrains the best
pairs of stage 1 (by valid P@10) at max_iter 20. The plan is saved before any training.
Finished runs found in raw_measurements.csv are not retrained, so a crash can be resumed.
"""
import csv
import logging
import time
import traceback
from datetime import datetime, timezone

from pyspark.ml.recommendation import ALS
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from src.common import ROOT, cfg_path, environment, get_spark, load_config, md_table, write_json
from src.evaluate import catalog_coverage, rating_metrics, summarize, user_metrics
from src.recommend import als_top_k

log = logging.getLogger(__name__)

FLOAT_BYTES = 4  # ALS keeps factors as float32 arrays
FIELDS = [
    "run_id", "stage", "rank", "reg_param", "max_iter", "seed", "implicit_prefs", "status",
    "fit_seconds", "transform_seconds", "recommend_seconds",
    "valid_rmse", "valid_mae", "valid_dropped_share",
    "p_at_10", "r_at_10", "map_at_10", "user_coverage", "list_coverage", "catalog_coverage",
    "n_users", "n_users_no_relevant", "users_with_short_list", "users_without_list",
    "user_factor_rows", "item_factor_rows", "user_factors_mb", "item_factors_mb",
    "model_path", "finished_at", "error",
]


def run_id(rank: int, reg_param: float, max_iter: int) -> str:
    return f"r{rank}_reg{reg_param}_it{max_iter}"


def train_and_validate(params: dict, cfg: dict, train: DataFrame, valid: DataFrame,
                       users: DataFrame, n_catalog: int) -> dict:
    k = cfg["k"]
    als = ALS(userCol="userId", itemCol="movieId", ratingCol="rating",
              rank=params["rank"], regParam=params["reg_param"], maxIter=params["max_iter"],
              seed=cfg["seed"], implicitPrefs=cfg["als"]["implicit_prefs"],
              coldStartStrategy=cfg["als"]["cold_start_strategy"])
    start = time.perf_counter()
    model = als.fit(train)  # fit materializes and caches both factor tables
    fit_s = time.perf_counter() - start
    model_path = f"{cfg['paths']['models']}/{params['run_id']}"
    model.write().overwrite().save(str(ROOT / model_path))

    start = time.perf_counter()
    predictions = model.transform(valid).cache()
    predictions.count()
    transform_s = time.perf_counter() - start
    rating = rating_metrics(predictions, valid.count())
    predictions.unpersist()

    start = time.perf_counter()
    recs = als_top_k(model, users, train, k, cfg["als"]["candidates"]).cache()
    recs.count()
    recommend_s = time.perf_counter() - start
    ranking = summarize(user_metrics(recs, valid, users, k, cfg["relevance_threshold"]), k)
    ranking.update(catalog_coverage(recs, n_catalog))
    recs.unpersist()

    n_users_f, n_items_f = model.userFactors.count(), model.itemFactors.count()
    return {
        **params, "status": "ok", "fit_seconds": fit_s, "transform_seconds": transform_s,
        "recommend_seconds": recommend_s, "valid_rmse": rating["rmse"],
        "valid_mae": rating["mae"], "valid_dropped_share": rating["dropped_share"],
        **{key: ranking[key] for key in (
            "p_at_10", "r_at_10", "map_at_10", "user_coverage", "list_coverage",
            "catalog_coverage", "n_users", "n_users_no_relevant",
            "users_with_short_list", "users_without_list")},
        "user_factor_rows": n_users_f, "item_factor_rows": n_items_f,
        "user_factors_mb": n_users_f * params["rank"] * FLOAT_BYTES / 2**20,
        "item_factors_mb": n_items_f * params["rank"] * FLOAT_BYTES / 2**20,
        "model_path": model_path,
    }


def read_runs(path) -> list[dict]:
    if not path.exists():
        return []
    with open(path, encoding="utf-8") as f:
        return list(csv.DictReader(f))


def append_run(path, row: dict) -> None:
    new_file = not path.exists()
    with open(path, "a", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=FIELDS)
        if new_file:
            writer.writeheader()
        writer.writerow({key: row.get(key, "") for key in FIELDS})


def select_config(runs: list[dict], rule: dict) -> tuple[dict, str]:
    """Best valid P@10; runs within `relative_tolerance` of it with enough coverage tie, cheapest wins."""
    ok = [r for r in runs if r["status"] == "ok"
          and float(r["user_coverage"]) >= rule["min_user_coverage"]]
    best = max(float(r[rule["metric"]]) for r in ok)
    near = [r for r in ok if float(r[rule["metric"]]) >= best * (1 - rule["relative_tolerance"])]

    def cost(r):
        return float(r["fit_seconds"]) + float(r["transform_seconds"]) + float(r["recommend_seconds"])

    chosen = min(near, key=cost)
    reason = (f"best valid {rule['metric']} = {best:.4f}; {len(near)} run(s) within "
              f"{rule['relative_tolerance']:.0%} of it with user coverage >= {rule['min_user_coverage']}: "
              f"{[r['run_id'] for r in near]}; chosen the cheapest one, {chosen['run_id']} "
              f"({rule['metric']} = {float(chosen[rule['metric']]):.4f}, "
              f"fit+transform+recommend = {cost(chosen):.1f} s)")
    return chosen, reason


def main() -> None:
    cfg = load_config()
    spark = get_spark(cfg, "hw07-train-als")
    results = cfg_path(cfg, "results")
    raw_path = results / "raw_measurements.csv"
    stage1, stage2 = cfg["als"]["stage1"], cfg["als"]["stage2"]

    plan = [{"stage": 1, "rank": r, "reg_param": reg, "max_iter": stage1["max_iter"]}
            for r in stage1["rank"] for reg in stage1["reg_param"]]
    write_json(results / "run_plan.json", {
        "created_at": datetime.now(timezone.utc).isoformat(),
        "seed": cfg["seed"], "implicit_prefs": cfg["als"]["implicit_prefs"],
        "cold_start_strategy": cfg["als"]["cold_start_strategy"],
        "stage1": plan,
        "stage2": {"rule": f"top {stage2['top_n']} (rank, reg_param) of stage 1 by valid P@10",
                   "max_iter": stage2["max_iter"]},
        "selection": cfg["selection"],
        "environment": environment(spark),
    })

    split = spark.read.parquet(str(cfg_path(cfg, "split")))
    train = split.filter(F.col("part") == "train").select("userId", "movieId", "rating").cache()
    valid = split.filter(F.col("part") == "valid").select("userId", "movieId", "rating").cache()
    users = valid.select("userId").distinct().cache()
    n_catalog = train.select("movieId").distinct().count()
    log.info("train %d, valid %d, valid users %d", train.count(), valid.count(), users.count())

    def run(params: dict) -> None:
        params = {**params, "run_id": run_id(params["rank"], params["reg_param"], params["max_iter"]),
                  "seed": cfg["seed"], "implicit_prefs": cfg["als"]["implicit_prefs"]}
        if any(r["run_id"] == params["run_id"] and r["status"] == "ok" for r in read_runs(raw_path)):
            log.info("%s already done, skipped", params["run_id"])
            return
        log.info("Training %s", params["run_id"])
        try:
            row = train_and_validate(params, cfg, train, valid, users, n_catalog)
        except Exception:  # a failed run is logged as a row and the grid goes on
            row = {**params, "status": "failed", "error": traceback.format_exc(limit=1)[-300:]}
            log.exception("%s failed", params["run_id"])
        row["finished_at"] = datetime.now(timezone.utc).isoformat()
        append_run(raw_path, row)
        log.info("%s: %s", params["run_id"], {key: row.get(key) for key in (
            "status", "fit_seconds", "valid_rmse", "p_at_10")})

    for params in plan:
        run(params)

    stage1_runs = [r for r in read_runs(raw_path) if r["stage"] == "1" and r["status"] == "ok"]
    best_pairs = sorted(stage1_runs, key=lambda r: float(r["p_at_10"]), reverse=True)[:stage2["top_n"]]
    for r in best_pairs:
        run({"stage": 2, "rank": int(r["rank"]), "reg_param": float(r["reg_param"]),
             "max_iter": stage2["max_iter"]})

    runs = read_runs(raw_path)
    chosen, reason = select_config(runs, cfg["selection"])
    write_json(results / "selected_config.json", {
        "fixed_at": datetime.now(timezone.utc).isoformat(),
        "run_id": chosen["run_id"],
        "params": {"rank": int(chosen["rank"]), "regParam": float(chosen["reg_param"]),
                   "maxIter": int(chosen["max_iter"]), "seed": int(chosen["seed"]),
                   "implicitPrefs": False},
        "model_path": chosen["model_path"],
        "reason": reason,
    })
    numeric = FIELDS[FIELDS.index("fit_seconds"):FIELDS.index("model_path")]
    rows = [{**r, **{key: (int if key.startswith(("n_", "users_")) or key.endswith("rows")
                           else float)(float(r[key])) for key in numeric}}
            for r in runs if r["status"] == "ok"]
    (results / "validation_table.md").write_text(
        md_table(rows, ["run_id", "stage", "rank", "reg_param", "max_iter"] + numeric),
        encoding="utf-8")
    log.info("Selected %s: %s", chosen["run_id"], reason)
    spark.stop()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    main()
