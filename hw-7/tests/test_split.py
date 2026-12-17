from src.prepare import check_split, failed_checks, split_by_time


def parts_of(spark, n, timestamps=None):
    timestamps = timestamps or list(range(n))
    df = spark.createDataFrame([(1, m, 4.0, t) for m, t in zip(range(1, n + 1), timestamps)],
                               "userId INT, movieId INT, rating DOUBLE, timestamp LONG")
    rows = split_by_time(df, 70, 15).orderBy("rn").collect()
    return [r["part"] for r in rows]


def test_boundaries_follow_rounding_rule(spark):
    assert parts_of(spark, 20).count("train") == 14   # floor(14.0)
    assert parts_of(spark, 20).count("valid") == 3    # floor(17.0) - 14
    assert parts_of(spark, 10) == ["train"] * 7 + ["valid"] + ["test"] * 2


def test_short_history_keeps_one_train_row(spark):
    assert parts_of(spark, 1) == ["train"]
    assert parts_of(spark, 2) == ["train", "test"]


def test_equal_timestamps_are_ordered_by_movie_id(spark):
    df = spark.createDataFrame([(1, m, 4.0, 5) for m in (30, 10, 20)],
                               "userId INT, movieId INT, rating DOUBLE, timestamp LONG")
    rows = split_by_time(df, 70, 15).orderBy("rn").collect()
    assert [r["movieId"] for r in rows] == [10, 20, 30]


def test_invariants_hold(ratings):
    stats = check_split(split_by_time(ratings, 70, 15), ratings.count())
    assert failed_checks(stats) == []
    assert stats["rows_before"] == stats["rows_after"]
    assert stats["users_with_equal_time_on_border"] > 0  # the fixture has ties on borders


def test_checks_catch_a_broken_split(ratings):
    from pyspark.sql import functions as F
    broken = split_by_time(ratings, 70, 15).withColumn(
        "part", F.when(F.col("rn") == 1, "test").otherwise(F.col("part")))
    assert "time_violations_train_test" in failed_checks(check_split(broken, ratings.count()))
