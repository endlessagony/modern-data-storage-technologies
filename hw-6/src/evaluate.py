"""Общий код: Spark-сессия, загрузка частей, метрики и сводный отчёт."""
import csv, json, os, platform, sys, time
from   pathlib             import Path
from   pyspark.sql         import SparkSession, functions as F
from   pyspark.ml.evaluation import BinaryClassificationEvaluator

ROOT    = Path(__file__).resolve().parents[1]
RESULTS = ROOT / "results"
EPS     = 1e-15


def load_config(path=ROOT / "configs" / "experiment.json"):
    return json.loads(Path(path).read_text())


def get_spark(cfg, app="hw06"):
    s = cfg["spark"]
    return (SparkSession.builder.master(s["master"]).appName(app)
            .config("spark.driver.memory", s["driver_memory"])
            .config("spark.sql.shuffle.partitions", s["shuffle_partitions"])
            .config("spark.ui.showConsoleProgress", "false")
            .getOrCreate())


def load_parts(spark, cfg):
    df = spark.read.parquet(str(ROOT / cfg["data_path"]))
    parts = {name: df.where(F.col("part") == name).drop("part")
                       .repartition(cfg["partitions"]).cache()
             for name in ("train", "valid", "test")}
    for p in parts.values():
        p.count()                                   # материализуем кеш до замеров
    return parts


def resources(spark, cfg):
    sc = spark.sparkContext
    return {"master": sc.master, "workers": 1, "cores": sc.defaultParallelism,
            "driver_memory": cfg["spark"]["driver_memory"],
            "partitions": cfg["partitions"], "python": platform.python_version(),
            "spark": spark.version}


def log_time(model, stage, repeat, seconds, res):
    path = RESULTS / "raw_measurements.csv"
    new  = not path.exists()
    with path.open("a", newline="") as f:
        w = csv.writer(f)
        if new:
            w.writerow(["model", "stage", "repeat", "seconds", "master", "cores",
                        "driver_memory", "partitions", "timestamp"])
        w.writerow([model, stage, repeat, round(seconds, 3), res["master"], res["cores"],
                    res["driver_memory"], res["partitions"], int(time.time())])


def metrics(pred, threshold, prob_col="p1"):
    """pred: id, label, p1 (вероятность класса 1). Один и тот же код для всех моделей."""
    out = {}
    for name, m in [("pr_auc", "areaUnderPR"), ("roc_auc", "areaUnderROC")]:
        out[name] = BinaryClassificationEvaluator(labelCol="label", rawPredictionCol=prob_col,
                                                  metricName=m).evaluate(pred)
    p = F.least(F.greatest(F.col(prob_col), F.lit(EPS)), F.lit(1 - EPS))
    yhat = (F.col(prob_col) >= threshold).cast("double")
    r = pred.agg(
        F.avg(-(F.col("label") * F.log(p) + (1 - F.col("label")) * F.log(1 - p))).alias("log_loss"),
        F.sum(yhat * F.col("label")).alias("tp"), F.sum(yhat).alias("pp"),
        F.sum("label").alias("pos"), F.avg((yhat == F.col("label")).cast("double")).alias("accuracy"),
    ).first()
    out.update(log_loss=r.log_loss, accuracy=r.accuracy, threshold=threshold,
               precision=r.tp / r.pp if r.pp else 0.0, recall=r.tp / r.pos)
    return out


def test_fingerprint(df):
    r = df.agg(F.count("*").alias("n"), F.sum(F.xxhash64("id")).alias("h")).first()
    return {"rows": r.n, "id_hash_sum": int(r.h)}


def save_predictions(pred, model):
    pred.select("id", "label", "p1").write.mode("overwrite").parquet(str(RESULTS / "pred" / model))


def update_json(path, key, value):
    path = Path(path)
    data = json.loads(path.read_text()) if path.exists() else {}
    data[key] = value
    path.write_text(json.dumps(data, indent=2, ensure_ascii=False))


def main():
    """Общий отчёт: одинаковые метрики на одной тестовой части для всех моделей."""
    cfg   = load_config()
    spark = get_spark(cfg, "hw06-evaluate")
    params = json.loads((RESULTS / "model_params.json").read_text())
    models = ["custom_sgd", "spark_logreg", "random_forest"]
    result, prints, thr_rows = {}, set(), []
    for m in models:
        pred = spark.read.parquet(str(RESULTS / "pred" / m)).cache()
        fp   = test_fingerprint(pred); prints.add(json.dumps(fp))
        result[m] = {"params": params[m], "test": fp, **metrics(pred, cfg["threshold"])}
        for t in cfg["threshold_grid"]:
            r = metrics(pred, t)
            thr_rows.append([m, t, round(r["precision"], 4), round(r["recall"], 4)])
    if len(prints) != 1:
        sys.exit(f"Тестовые части различаются: {prints}")
    times = {}
    with (RESULTS / "raw_measurements.csv").open() as f:
        for row in csv.DictReader(f):
            times.setdefault((row["model"], row["stage"]), []).append(float(row["seconds"]))
    import statistics
    for m in models:
        for st in ("fit", "predict", "tuning"):
            v = times.get((m, st), [])
            result[m][f"{st}_seconds_median"] = statistics.median(v) if v else None
            result[m][f"{st}_repeats"] = len(v)
    result["threshold_table"] = thr_rows
    (RESULTS / "metrics.json").write_text(json.dumps(result, indent=2, ensure_ascii=False))
    with (RESULTS / "threshold_effect.csv").open("w", newline="") as f:
        csv.writer(f).writerows([["model", "threshold", "precision", "recall"], *thr_rows])
    rows = ["| Метрика | " + " | ".join(models) + " |", "|---" * (len(models) + 1) + "|"]
    for k in ["pr_auc", "roc_auc", "log_loss", "precision", "recall", "accuracy",
              "fit_seconds_median", "predict_seconds_median", "tuning_seconds_median"]:
        rows.append(f"| {k} | " + " | ".join(
            "—" if result[m][k] is None else f"{result[m][k]:.4f}" for m in models) + " |")
    (RESULTS / "comparison_table.md").write_text("\n".join(rows) + "\n")
    print("\n".join(rows))


if __name__ == "__main__":
    main()
