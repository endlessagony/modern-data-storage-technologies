"""Task 1: per-user temporal split 70/15/15 and automatic split checks."""
import csv
import logging
import shutil

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from src.common import ROOT, cfg_path, get_spark, load_config, write_json

log = logging.getLogger(__name__)

RATINGS_SCHEMA = "userId INT, movieId INT, rating DOUBLE, timestamp LONG"
PARTS = ("train", "valid", "test")


def split_by_time(ratings: DataFrame, train_pct: int, valid_pct: int) -> DataFrame:
    """Label each rating train/valid/test inside its user by order (timestamp, movieId).

    Rounding rule (integer arithmetic, no float artefacts):
    train_end = max(1, floor(n * train_pct / 100)),
    valid_end = max(train_end, floor(n * (train_pct + valid_pct) / 100)),
    positions after valid_end go to test. Equal timestamps are ordered by movieId.
    """
    by_user = Window.partitionBy("userId")
    return (
        ratings
        .withColumn("rn", F.row_number().over(by_user.orderBy("timestamp", "movieId")))
        .withColumn("n", F.count(F.lit(1)).over(by_user))
        .withColumn("train_end", F.greatest(F.lit(1), F.expr(f"(n * {train_pct}) div 100")))
        .withColumn("valid_end", F.greatest(
            F.col("train_end"), F.expr(f"(n * {train_pct + valid_pct}) div 100")))
        .withColumn("part", F.when(F.col("rn") <= F.col("train_end"), "train")
                    .when(F.col("rn") <= F.col("valid_end"), "valid")
                    .otherwise("test"))
        .drop("n", "train_end", "valid_end")
    )


def check_split(split: DataFrame, n_raw: int) -> dict:
    """Split invariants; every *_violations / users_without_train value must be 0."""
    # A (userId, movieId) pair that lands in two parts means the parts intersect.
    overlap = (split.groupBy("userId", "movieId")
               .agg(F.countDistinct("part").alias("n_parts"))
               .filter(F.col("n_parts") > 1).count())

    bounds = split.groupBy("userId").pivot("part", list(PARTS)).agg(
        F.count(F.lit(1)).alias("n"),
        F.min(F.struct("timestamp", "movieId")).alias("lo"),
        F.max(F.struct("timestamp", "movieId")).alias("hi"),
    )

    def count_if(cond):
        return F.sum(F.when(cond, 1).otherwise(0))

    def later(a, b):
        # Max time of part a is after min time of part b; null (missing part) is no violation.
        return F.col(f"{a}_hi.timestamp") > F.col(f"{b}_lo.timestamp")

    def key_disorder(a, b):
        # Second key check: (timestamp, movieId) of a must be strictly before b.
        return F.col(f"{a}_hi") >= F.col(f"{b}_lo")

    stats = bounds.agg(
        F.count(F.lit(1)).alias("n_users"),
        count_if(later("train", "valid")).alias("time_violations_train_valid"),
        count_if(later("valid", "test")).alias("time_violations_valid_test"),
        count_if(later("train", "test")).alias("time_violations_train_test"),
        count_if(key_disorder("train", "valid") | key_disorder("valid", "test")
                 | key_disorder("train", "test")).alias("order_key_violations"),
        count_if((F.col("train_hi.timestamp") == F.col("valid_lo.timestamp"))
                 | (F.col("valid_hi.timestamp") == F.col("test_lo.timestamp"))
                 ).alias("users_with_equal_time_on_border"),
        count_if(F.col("train_n").isNull()).alias("users_without_train"),
        count_if(F.col("valid_n").isNull()).alias("users_without_valid"),
        count_if(F.col("test_n").isNull()).alias("users_without_test"),
        count_if(F.col("valid_n").isNull() & F.col("test_n").isNull())
        .alias("users_without_valid_and_test"),
    ).first().asDict()

    n_split = split.count()
    stats.update(overlapping_pairs=overlap, rows_before=n_raw, rows_after=n_split,
                 rows_lost=n_raw - n_split)
    return stats


def failed_checks(stats: dict) -> list[str]:
    must_be_zero = [k for k in stats if k.endswith("violations") or k.startswith("time_")]
    must_be_zero += ["overlapping_pairs", "users_without_train", "rows_lost"]
    return [k for k in must_be_zero if stats[k] != 0]


def cold_start_profile(split: DataFrame) -> dict:
    """Users and movies of valid/test that never appear in train."""
    train = split.filter(F.col("part") == "train")
    train_users = train.select("userId").distinct()
    train_items = train.select("movieId").distinct()
    profile = {"train_users": train_users.count(), "train_movies": train_items.count()}
    for part in ("valid", "test"):
        rows = split.filter(F.col("part") == part)
        users = rows.select("userId").distinct()
        items = rows.select("movieId").distinct()
        n_users, n_items, n_rows = users.count(), items.count(), rows.count()
        cold_users = users.join(train_users, "userId", "left_anti").count()
        cold_items = items.join(train_items, "movieId", "left_anti").count()
        cold_rows = rows.join(train_items, "movieId", "left_anti").count()
        profile[part] = {
            "rows": n_rows, "users": n_users, "movies": n_items,
            "cold_users": cold_users, "cold_user_share": cold_users / max(n_users, 1),
            "cold_movies": cold_items, "cold_movie_share": cold_items / max(n_items, 1),
            "rows_with_cold_movie": cold_rows, "cold_movie_row_share": cold_rows / max(n_rows, 1),
        }
    return profile


def main() -> None:
    cfg = load_config()
    spark = get_spark(cfg, "hw07-prepare")
    results = cfg_path(cfg, "results")

    ratings = spark.read.csv(str(cfg_path(cfg, "ratings")), header=True, schema=RATINGS_SCHEMA)
    user_mod = cfg["sample"]["user_mod"]
    if user_mod > 1:  # deterministic user sample, every rating of a kept user stays
        ratings = ratings.filter(F.col("userId") % user_mod == 0)
    n_raw = ratings.count()
    log.info("ratings.csv rows: %d", n_raw)

    split_dir = str(cfg_path(cfg, "split"))
    split_by_time(ratings, cfg["split"]["train_pct"], cfg["split"]["valid_pct"]) \
        .write.mode("overwrite").parquet(split_dir)
    split = spark.read.parquet(split_dir).cache()

    checks = check_split(split, n_raw)
    write_json(results / "split_checks.json", checks)
    failed = failed_checks(checks)
    if failed:
        raise AssertionError(f"Split checks failed: {failed}")
    log.info("All split checks passed: %s", checks)

    parts = {r["part"]: r["count"] for r in split.groupBy("part").count().collect()}
    profile = {"rows_by_part": parts,
               "split_rule": cfg["split"],
               "users_without_valid": checks["users_without_valid"],
               "users_without_test": checks["users_without_test"],
               **cold_start_profile(split)}
    write_json(results / "split_profile.json", profile)

    # One user's parts: the first user whose part border falls between equal timestamps.
    by_rn = Window.partitionBy("userId").orderBy("rn")
    border_tie = (split
                  .withColumn("prev_part", F.lag("part").over(by_rn))
                  .withColumn("prev_ts", F.lag("timestamp").over(by_rn))
                  .filter((F.col("part") != F.col("prev_part")) & (F.col("timestamp") == F.col("prev_ts")))
                  .agg(F.min("userId")).first()[0])
    example_user = border_tie or split.agg(F.min("userId")).first()[0]
    rows = (split.filter(F.col("userId") == example_user)
            .orderBy("rn").select("userId", "movieId", "rating", "timestamp", "rn", "part").collect())
    with open(results / "split_example.csv", "w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(rows[0].__fields__)
        writer.writerows(rows)

    readme = cfg_path(cfg, "dataset_readme")
    if readme.exists():
        shutil.copy(readme, ROOT / "dataset" / "README.txt")
    spark.stop()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    main()
