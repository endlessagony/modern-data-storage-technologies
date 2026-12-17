"""Task 4 and 5: rating and ranking metrics, coverage, comparison of the three systems.

Definitions (k = 10, U = users that have at least one row in the evaluated part):
  rel_u   = movies of user u in that part with rating >= 4.0; U_rel = {u in U: |rel_u| > 0}
  hits_u  = |top_k(u) & rel_u|, where top_k(u) may be shorter than k or empty
  P@k     = mean over U of hits_u / k                     (denominator is always k)
  R@k     = mean over U_rel of hits_u / |rel_u|
  AP@k(u) = sum_{i<=k} rel_u(i) * hits_u(i) / i / min(|rel_u|, k);  MAP@k = mean over U_rel
  user coverage    = |{u in U: |top_k(u)| > 0}| / |U|
  list coverage    = |{u in U: |top_k(u)| = k}| / |U|
  catalog coverage = |movies present in at least one top_k list| / |movies in train|
A user without a list stays in U (and in U_rel) with zero hits.
"""
import logging

from pyspark.ml.recommendation import ALSModel
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from src.common import ROOT, cfg_path, get_spark, load_config, md_table, read_json, write_json
from src.recommend import popularity_table, popularity_top_k

log = logging.getLogger(__name__)

FORMULAS = {
    "p_at_10": "mean over U of hits_u / 10",
    "r_at_10": "mean over U_rel of hits_u / |rel_u|",
    "map_at_10": "mean over U_rel of sum_i rel(i) * hits(i) / i / min(|rel_u|, 10)",
    "user_coverage": "users with >= 1 recommendation / |U|",
    "list_coverage": "users with exactly 10 recommendations / |U|",
    "catalog_coverage": "distinct recommended movies / distinct movies in train",
    "rmse": "sqrt(mean((prediction - rating)^2)) over rows with a prediction",
    "mae": "mean(|prediction - rating|) over rows with a prediction",
    "dropped_share": "(rows - rows with prediction) / rows",
}


def rating_metrics(predictions: DataFrame, n_rows: int) -> dict:
    """RMSE/MAE on rows kept by coldStartStrategy='drop' and the share of dropped rows."""
    row = predictions.agg(
        F.count(F.lit(1)).alias("n_pred"),
        F.sqrt(F.avg((F.col("prediction") - F.col("rating")) ** 2)).alias("rmse"),
        F.avg(F.abs(F.col("prediction") - F.col("rating"))).alias("mae"),
    ).first()
    return {"rows": n_rows, "rows_with_prediction": row["n_pred"],
            "dropped_rows": n_rows - row["n_pred"],
            "dropped_share": (n_rows - row["n_pred"]) / n_rows,
            "rmse": row["rmse"], "mae": row["mae"]}


def user_metrics(recs: DataFrame, truth: DataFrame, users: DataFrame,
                 k: int, threshold: float) -> DataFrame:
    """One row per evaluated user: list length, hits, P@k, R@k, AP@k (null when no relevant)."""
    relevant = (truth.filter(F.col("rating") >= threshold)
                .select("userId", "movieId", F.lit(1).alias("hit")))
    n_rel = relevant.groupBy("userId").agg(F.count(F.lit(1)).alias("n_rel"))
    by_rank = (Window.partitionBy("userId").orderBy("rank")
               .rowsBetween(Window.unboundedPreceding, Window.currentRow))
    lists = (
        recs.select("userId", "movieId", "rank")
        .join(relevant, ["userId", "movieId"], "left").fillna(0, ["hit"])
        .withColumn("hits_so_far", F.sum("hit").over(by_rank))
        .groupBy("userId").agg(
            F.count(F.lit(1)).alias("n_recs"),
            F.sum("hit").alias("n_hits"),
            F.sum(F.col("hit") * F.col("hits_so_far") / F.col("rank")).alias("ap_sum"))
    )
    has_rel = F.col("n_rel") > 0
    return (
        users.select("userId").distinct()
        .join(lists, "userId", "left").join(n_rel, "userId", "left")
        .fillna(0, ["n_recs", "n_hits", "ap_sum", "n_rel"])
        .withColumn("p_at_k", F.col("n_hits") / k)
        .withColumn("r_at_k", F.when(has_rel, F.col("n_hits") / F.col("n_rel")))
        .withColumn("ap_at_k", F.when(has_rel, F.col("ap_sum") / F.least(F.col("n_rel"), F.lit(k))))
    )


def summarize(per_user: DataFrame, k: int) -> dict:
    """Average per-user metrics; F.avg skips nulls, so R@k and MAP@k use U_rel only."""
    def count_if(cond):
        return F.sum(F.when(cond, 1).otherwise(0))

    row = per_user.agg(
        F.count(F.lit(1)).alias("n_users"),
        count_if(F.col("n_rel") == 0).alias("n_users_no_relevant"),
        F.avg("p_at_k").alias(f"p_at_{k}"),
        F.avg("r_at_k").alias(f"r_at_{k}"),
        F.avg("ap_at_k").alias(f"map_at_{k}"),
        count_if(F.col("n_recs") > 0).alias("users_with_list"),
        count_if(F.col("n_recs") == k).alias("users_with_full_list"),
        count_if((F.col("n_recs") > 0) & (F.col("n_recs") < k)).alias("users_with_short_list"),
        count_if(F.col("n_recs") == 0).alias("users_without_list"),
    ).first().asDict()
    row = {key: 0 if value is None and key.startswith(("n_", "users_")) else value
           for key, value in row.items()}  # an empty group sums to null
    n = row["n_users"]
    row["user_coverage"] = row["users_with_list"] / n if n else None
    row["list_coverage"] = row["users_with_full_list"] / n if n else None
    return row


def catalog_coverage(recs: DataFrame, n_catalog: int) -> dict:
    n_recommended = recs.select("movieId").distinct().count()
    return {"recommended_movies": n_recommended, "catalog_movies": n_catalog,
            "catalog_coverage": n_recommended / n_catalog}


def history_groups(train: DataFrame, users: DataFrame, rare_max: int) -> DataFrame:
    """cold: no train ratings; rare: 1..rare_max; sufficient: more than rare_max."""
    n_train = train.groupBy("userId").agg(F.count(F.lit(1)).alias("n_train"))
    return (users.select("userId").distinct().join(n_train, "userId", "left")
            .fillna(0, ["n_train"])
            .withColumn("group", F.when(F.col("n_train") == 0, "cold")
                        .when(F.col("n_train") <= rare_max, "rare").otherwise("sufficient")))


def main() -> None:
    cfg = load_config()
    spark = get_spark(cfg, "hw07-evaluate")
    results = cfg_path(cfg, "results")
    k, thr = cfg["k"], cfg["relevance_threshold"]
    selected = read_json(results / "selected_config.json")  # test opens only after selection
    summary = read_json(results / "recommend_summary.json")

    split = spark.read.parquet(str(cfg_path(cfg, "split")))
    train = split.filter(F.col("part") == "train").cache()
    test = split.filter(F.col("part") == "test").cache()
    users = test.select("userId").distinct().cache()
    n_catalog = train.select("movieId").distinct().count()
    groups = history_groups(train, users, cfg["groups"]["rare_max_train"]).cache()

    model = ALSModel.load(str(ROOT / selected["model_path"]))
    rating = rating_metrics(model.transform(test), test.count())

    empty_history = spark.createDataFrame([], "userId INT, movieId INT")
    popularity = popularity_table(train, cfg["popularity"]["min_count"])
    methods = {
        "ALS": spark.read.parquet(str(results / "top10.parquet")),
        "Popularity": spark.read.parquet(str(results / "top10_popularity.parquet")),
        "ALS + fallback": spark.read.parquet(str(results / "top10_hybrid.parquet")),
        # Simulation: the same users treated as new, i.e. history unknown to the system.
        "Popularity, history hidden": popularity_top_k(users, empty_history, popularity, k,
                                                       cfg["popularity"]["pool"]),
    }
    seconds = {"ALS": summary["seconds"]["als"], "Popularity": summary["seconds"]["popularity"],
               "ALS + fallback": summary["seconds"]["hybrid"]}

    ranking, coverage, by_group = {}, {}, []
    for name, recs in methods.items():
        per_user = user_metrics(recs, test, users, k, thr).join(groups, "userId").cache()
        overall = summarize(per_user, k)
        overall.update(catalog_coverage(recs.join(users, "userId", "left_semi"), n_catalog))
        overall["top10_seconds"] = seconds.get(name)
        ranking[name] = overall
        coverage[name] = {key: overall[key] for key in (
            "n_users", "users_with_list", "user_coverage", "users_with_full_list",
            "list_coverage", "users_with_short_list", "users_without_list",
            "recommended_movies", "catalog_movies", "catalog_coverage")}
        for group in ("sufficient", "rare", "cold"):
            stats = summarize(per_user.filter(F.col("group") == group), k)
            stats.update(method=name, group=group,
                         applicable="yes" if stats["n_users"] else "no (empty group)")
            by_group.append(stats)
        per_user.unpersist()

    group_sizes = {r["group"]: r["count"] for r in groups.groupBy("group").count().collect()}
    write_json(results / "metrics.json", {
        "selected_config": selected["params"],
        "evaluation_users": "U = users with >= 1 test row; U_rel = users of U with a test rating >= 4.0",
        "formulas": FORMULAS,
        "test_rating_metrics": rating,
        "test_ranking_metrics": ranking,
        "by_history_group": by_group,
        "history_group_rule": {"cold": "0 train ratings",
                               "rare": f"1..{cfg['groups']['rare_max_train']} train ratings",
                               "sufficient": f"> {cfg['groups']['rare_max_train']} train ratings",
                               "sizes": group_sizes},
    })
    write_json(results / "coverage.json", {"formulas": {key: FORMULAS[key] for key in (
        "user_coverage", "list_coverage", "catalog_coverage")}, "test": coverage})

    main_cols = ["method", f"p_at_{k}", f"r_at_{k}", f"map_at_{k}", "user_coverage",
                 "list_coverage", "catalog_coverage", "top10_seconds"]
    table_rows = [{"method": name, **stats} for name, stats in ranking.items()]
    group_cols = ["method", "group", "n_users", "n_users_no_relevant", f"p_at_{k}",
                  f"r_at_{k}", f"map_at_{k}", "user_coverage", "list_coverage", "applicable"]
    rating_cols = ["rows", "rows_with_prediction", "dropped_rows", "dropped_share", "rmse", "mae"]
    (results / "final_table.md").write_text(
        f"# Test results, config {selected['run_id']}\n\n"
        "## Rating error\n\n" + md_table([rating], rating_cols)
        + "\n## Ranking and coverage (same test users)\n\n" + md_table(table_rows, main_cols)
        + "\n## By history group\n\n" + md_table(by_group, group_cols),
        encoding="utf-8")
    log.info("Final table written to %s", results / "final_table.md")
    spark.stop()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    main()
