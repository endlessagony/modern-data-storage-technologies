"""Download, clean and scale the household power data, then save the profile and the control set."""

import hashlib
import json
import urllib.request
import zipfile
from datetime import datetime, timezone

from pyspark.ml.feature import VectorAssembler
from pyspark.ml.stat import Correlation
from pyspark.sql import functions as F

from src.common import FEATURES, ROOT, all_finite, get_spark, load_config, load_prepared

RAW_COLUMNS = [
    "Global_active_power",
    "Global_reactive_power",
    "Voltage",
    "Global_intensity",
    "Sub_metering_1",
    "Sub_metering_2",
    "Sub_metering_3",
]


def sha256(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def fetch(cfg):
    path = ROOT / cfg["paths"]["raw_zip"]
    if not path.exists():
        path.parent.mkdir(parents=True, exist_ok=True)
        urllib.request.urlretrieve(cfg["source"]["url"], path)
    if sha256(path) != cfg["source"]["sha256"]:
        raise ValueError(f"checksum mismatch for {path}")
    with zipfile.ZipFile(path) as archive:
        archive.extractall(path.parent)
    return path.with_suffix(".txt")


def read_raw(spark, path):
    df = spark.read.csv(str(path), sep=";", header=True, nullValue="?")
    ts = F.to_timestamp(F.concat_ws(" ", "Date", "Time"), "d/M/yyyy HH:mm:ss")
    df = df.select(
        (F.unix_timestamp(ts) / 60).cast("long").alias("id"),
        # the last feature, sub_metering_rest, is derived below
        *[F.col(raw).cast("double").alias(name) for raw, name in zip(RAW_COLUMNS, FEATURES[:-1], strict=True)],
    )
    rest = (
        F.col("global_active_power") * 1000 / 60
        - F.col("sub_metering_1")
        - F.col("sub_metering_2")
        - F.col("sub_metering_3")
    )
    return df.withColumn("sub_metering_rest", rest)


def clean(df):
    """Drop rows with a null, NaN or infinite feature; clip the rounding noise in sub_metering_rest."""
    return df.filter(all_finite(FEATURES)).withColumn("sub_metering_rest", F.greatest("sub_metering_rest", F.lit(0.0)))


def split(df, seed, holdout_percent):
    bucket = F.pmod(F.xxhash64("id", F.lit(seed)), F.lit(100))
    return df.withColumn("part", F.when(bucket < holdout_percent, "holdout").otherwise("work"))


def scale(df, params):
    cols = []
    for name, p in params.items():
        x = F.least(F.greatest(F.col(name), F.lit(p["lo"])), F.lit(p["hi"]))
        if p["log1p"]:
            x = F.log1p(x)
        cols.append(((x - p["mean"]) / p["std"]).alias(name))
    return df.select("id", "part", *cols)


def fit_scaler(work, quantiles, log_columns):
    """Winsorization bounds, log flags and z-score moments, all estimated on the work part only."""
    bounds = work.approxQuantile(FEATURES, quantiles, 1e-4)
    params = {
        c: {"lo": lo, "hi": hi, "log1p": c in log_columns, "mean": 0.0, "std": 1.0}
        for c, (lo, hi) in zip(FEATURES, bounds, strict=True)
    }
    moments = scale(work, params).agg(*[F.mean(c) for c in FEATURES], *[F.stddev(c) for c in FEATURES]).first()
    for i, c in enumerate(FEATURES):
        params[c]["mean"], params[c]["std"] = moments[i], moments[i + len(FEATURES)]
    return params


def describe(df):
    stats = df.select(FEATURES).summary("count", "mean", "stddev", "min", "1%", "50%", "99%", "max").collect()
    return {c: {row["summary"]: float(row[c]) for row in stats} for c in FEATURES}


def main():
    cfg = load_config("data.yaml")
    paths = {k: ROOT / v for k, v in cfg["paths"].items()}
    spark = get_spark("prepare", partitions=cfg["partitions"])

    raw = read_raw(spark, fetch(cfg)).cache()
    data = split(clean(raw), cfg["seed"], cfg["holdout_percent"]).cache()
    work = data.filter("part = 'work'")
    params = fit_scaler(work, cfg["winsor_quantiles"], cfg["cleaning"]["log1p"])

    scale(data, params).repartition(cfg["partitions"], "id").sortWithinPartitions("id").write.mode("overwrite").parquet(
        str(paths["prepared"])
    )
    scaled_work = load_prepared(spark, paths["prepared"], cfg["partitions"])

    control = (
        scaled_work.orderBy(F.xxhash64("id", F.lit(cfg["seed"]))).limit(cfg["control_size"]).orderBy("id").toPandas()
    )
    control.to_csv(paths["control"], index=False)

    vectors = VectorAssembler(inputCols=FEATURES, outputCol="v").transform(scaled_work)
    n_raw, n_clean, n_work = raw.count(), data.count(), work.count()
    first, last = data.agg(F.min("id"), F.max("id")).first()
    profile = {
        "rows_raw": n_raw,
        "rows_dropped_non_finite": n_raw - n_clean,
        "rows_work": n_work,
        "rows_holdout": n_clean - n_work,
        "unique_ids": data.select("id").distinct().count() == n_clean,
        "distinct_feature_vectors_work": work.select(FEATURES).distinct().count(),
        "dimension": len(FEATURES),
        "partitions": scaled_work.rdd.getNumPartitions(),
        "period": [str(datetime.fromtimestamp(m * 60, timezone.utc)) for m in (first, last)],
        "features_work_raw": describe(work),
        "features_work_scaled": describe(scaled_work),
        "scaler": params,
        "correlation_work_scaled": Correlation.corr(vectors, "v").first()[0].toArray().round(4).tolist(),
        "control_set": {"path": cfg["paths"]["control"], "rows": len(control), "sha256": sha256(paths["control"])},
    }
    paths["profile"].write_text(json.dumps(profile, indent=2, ensure_ascii=False), encoding="utf-8")
    print(
        json.dumps(
            {
                k: profile[k]
                for k in [
                    "rows_raw",
                    "rows_dropped_non_finite",
                    "rows_work",
                    "rows_holdout",
                    "partitions",
                    "control_set",
                ]
            },
            indent=2,
        )
    )
    spark.stop()


if __name__ == "__main__":
    main()
