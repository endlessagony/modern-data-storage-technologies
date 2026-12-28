"""RFM-признаки, стандартизация и сравнение KMeans с k=2 и k=4. Результат пишется в схему stg."""

import argparse
import json
import os

from pyspark.ml.clustering import KMeans
from pyspark.ml.evaluation import ClusteringEvaluator
from pyspark.ml.feature import StandardScaler, VectorAssembler
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

ALGORITHM = "kmeans_rfm_zscore_v1"
FEATURES = ["recency_days", "frequency", "monetary_rub"]
PARTITIONS = 4
KMEANS_PARAMS = {
    "seed": 42,
    "maxIter": 30,
    "initMode": "k-means||",
    "distanceMeasure": "euclidean",
}

parser = argparse.ArgumentParser()
parser.add_argument("--as-of", required=True)
parser.add_argument("--history-start", required=True)
args = parser.parse_args()

# stringtype=unspecified позволяет записать строку JSON в колонку jsonb
jdbc_url = f"jdbc:postgresql://{os.environ['PGHOST']}/{os.environ['PGDATABASE']}?stringtype=unspecified"
jdbc_options = {
    "user": os.environ["PGUSER"],
    "password": os.environ["PGPASSWORD"],
    "driver": "org.postgresql.Driver",
    # Перезапись очищает таблицу, но сохраняет её определение
    "truncate": "true",
}

spark = SparkSession.builder.appName("train_segments").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

# Верхняя граница окна отсекает октябрь ещё на чтении
orders = spark.read.jdbc(jdbc_url, "dds.orders", properties=jdbc_options).where(
    (F.col("status") == "paid")
    & (F.col("order_date") >= F.lit(args.history_start).cast("date"))
    & (F.col("order_date") < F.lit(args.as_of).cast("date"))
)

# Число разделов и порядок строк фиксированы: от них зависит инициализация k-means||
rfm = (
    orders.groupBy("customer_id")
    .agg(
        F.date_diff(F.lit(args.as_of).cast("date"), F.max("order_date")).alias("recency_days"),
        F.count("*").alias("frequency"),
        F.sum("amount_rub").cast("long").alias("monetary_rub"),
    )
    .repartition(PARTITIONS, "customer_id")
    .sortWithinPartitions("customer_id")
)

assembled = VectorAssembler(inputCols=FEATURES, outputCol="raw_features").transform(rfm)
# withStd использует выборочное стандартное отклонение (делитель n - 1)
scaler = StandardScaler(
    inputCol="raw_features", outputCol="features", withMean=True, withStd=True
).fit(assembled)
vectors = scaler.transform(assembled).cache()
print(f"Клиентов в когорте: {vectors.count()}, разделов: {vectors.rdd.getNumPartitions()}")

evaluator = ClusteringEvaluator(metricName="silhouette", distanceMeasure="squaredEuclidean")
models = []
for k in (2, 4):
    model = KMeans(k=k, **KMEANS_PARAMS).fit(vectors)
    predictions = model.transform(vectors).cache()
    centers = model.clusterCenters()
    # summary.trainingCost посчитан до последнего сдвига центров, поэтому SSE считаем по итоговым
    distance = F.udf(lambda v, segment, c=centers: float(v.squared_distance(c[segment])), "double")
    models.append(
        {
            "k": k,
            "sse": predictions.select(F.sum(distance("features", "prediction"))).first()[0],
            "silhouette": evaluator.evaluate(predictions),
            "sizes": sorted(tuple(row) for row in predictions.groupBy("prediction").count().collect()),
            "predictions": predictions,
            "params": {
                **KMEANS_PARAMS,
                "k": k,
                "partitions": PARTITIONS,
                "iterations": model.summary.numIter,
                "features": FEATURES,
                "scaler_mean": scaler.mean.tolist(),
                "scaler_std": scaler.std.tolist(),
                "centers_scaled": [center.tolist() for center in centers],
            },
        }
    )

# Больший силуэт до округления, при равенстве меньшее k
selected = max(models, key=lambda m: (m["silhouette"], -m["k"]))
for m in models:
    print(f"k={m['k']} SSE={m['sse']!r} silhouette={m['silhouette']!r} sizes={m['sizes']}")
print(f"Выбрана модель k={selected['k']}")

outputs = {
    "stg.customer_segments": selected["predictions"].select(
        "customer_id",
        F.lit(selected["k"]).alias("k"),
        F.col("prediction").alias("segment"),
        *FEATURES,
    ),
    "stg.model_results": spark.createDataFrame(
        [
            (m["k"], ALGORITHM, json.dumps(m["params"]), m["sse"], m["silhouette"], m is selected)
            for m in models
        ],
        "k int, algorithm string, params string, sse double, silhouette double, is_selected boolean",
    ),
    "stg.segment_sizes": spark.createDataFrame(
        [(m["k"], segment, customers) for m in models for segment, customers in m["sizes"]],
        "k int, segment int, customers long",
    ),
}
for table, df in outputs.items():
    df.write.jdbc(jdbc_url, table, mode="overwrite", properties=jdbc_options)

spark.stop()
