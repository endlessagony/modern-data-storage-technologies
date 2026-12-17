"""Генерация N строк (как в семинаре 9) и стабильное разбиение по хешу id."""
import argparse, json
from   pyspark.sql import functions as F
from   evaluate    import ROOT, RESULTS, load_config, get_spark


def build(spark, n, partitions, split):
    def unit_hash(name):
        return F.pmod(F.xxhash64("id", F.lit(name)), F.lit(1_000_000)) / F.lit(1_000_000.0)
    data = spark.range(n, numPartitions=partitions)
    for name in ["x1", "x2", "x3", "x4", "x5", "noise"]:
        data = data.withColumn(name, unit_hash(name))
    score = (2 * F.col("x1") - 1.3 * F.col("x2") + F.sin(6 * F.col("x3"))
             + 0.8 * F.col("x4") * F.col("x5") + 0.4 * (F.col("noise") - 0.5))
    bucket = F.pmod(F.xxhash64("id", F.lit("split")), F.lit(100))
    part = (F.when(bucket < split["train_lt"], "train")
             .when(bucket < split["valid_lt"], "valid").otherwise("test"))
    return (data.withColumn("label", (score > 0.7).cast("double"))
                .withColumn("part", part).drop("noise"))


def main():
    ap = argparse.ArgumentParser(); ap.add_argument("--rows", type=int)
    args, cfg = ap.parse_args(), load_config()
    n     = args.rows or cfg["rows"]
    spark = get_spark(cfg, "hw06-prepare")
    build(spark, n, cfg["partitions"], cfg["split"]).write.mode("overwrite").parquet(
        str(ROOT / cfg["data_path"]))
    df = spark.read.parquet(str(ROOT / cfg["data_path"]))
    prof = {r.part: {"rows": r.rows, "class1_share": round(r.share, 5), "distinct_id": r.ids}
            for r in df.groupBy("part").agg(F.count("*").alias("rows"), F.avg("label").alias("share"),
                                             F.countDistinct("id").alias("ids")).collect()}
    assert all(v["rows"] == v["distinct_id"] for v in prof.values())
    profile = {"schema_version": cfg["schema_version"], "seed": cfg["seed"], "rows_total": n,
               "schema": df.schema.simpleString(), "split_rule": "pmod(xxhash64(id,'split'),100): "
               "<70 train, <85 valid, else test", "parts": prof}
    RESULTS.mkdir(exist_ok=True)
    (RESULTS / "data_profile.json").write_text(json.dumps(profile, indent=2, ensure_ascii=False))
    print(json.dumps(profile, indent=2, ensure_ascii=False))


if __name__ == "__main__":
    main()
