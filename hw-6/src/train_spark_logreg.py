"""Контрольная модель: Spark ML LogisticRegression на тех же признаках и частях."""
import time
from   pyspark.ml.feature        import VectorAssembler
from   pyspark.ml.classification import LogisticRegression
from   pyspark.ml.functions      import vector_to_array
from   pyspark.sql               import functions as F
from   evaluate                  import RESULTS, load_config, get_spark, load_parts, resources, \
                                        log_time, save_predictions, update_json


def main():
    cfg   = load_config()
    spark = get_spark(cfg, "hw06-spark-lr")
    parts = load_parts(spark, cfg)
    res   = resources(spark, cfg)
    asm   = VectorAssembler(inputCols=cfg["features"], outputCol="features")
    train, test = asm.transform(parts["train"]).cache(), asm.transform(parts["test"]).cache()
    train.count(); test.count()
    # standardization=False: та же шкала признаков и тот же штраф (l2/2)||w||^2, что у своего SGD
    lr = LogisticRegression(featuresCol="features", labelCol="label",
                            standardization=False, **cfg["spark_lr"])
    for rep in range(1, cfg["repeats"] + 1):
        t0 = time.perf_counter(); model = lr.fit(train)
        log_time("spark_logreg", "fit", rep, time.perf_counter() - t0, res)
        t0 = time.perf_counter()
        pred = (model.transform(test)
                .select("id", "label", vector_to_array("probability")[1].alias("p1")).cache())
        pred.count()
        log_time("spark_logreg", "predict", rep, time.perf_counter() - t0, res)
    save_predictions(pred, "spark_logreg")
    update_json(RESULTS / "model_params.json", "spark_logreg", {
        **cfg["spark_lr"], "standardization": False, "iterations": model.summary.totalIterations,
        "w": list(map(float, model.coefficients)), "b": float(model.intercept)})
    print(model.coefficients, model.intercept)


if __name__ == "__main__":
    main()
