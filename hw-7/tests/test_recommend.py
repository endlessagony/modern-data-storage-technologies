from pyspark.sql import functions as F

from src.recommend import (als_top_k, fill_with_popularity, popularity_table, popularity_top_k,
                           recommend, top_k)
from tests.conftest import fit_als

K, CANDIDATES, POOL = 10, 30, 100


def collect(df):
    return [(r["userId"], r["movieId"], r["rank"]) for r in df.orderBy("userId", "rank").collect()]


def test_seen_movie_not_in_top10(model, train):
    recs = als_top_k(model, train.select("userId"), train, K, CANDIDATES)
    assert recs.count() > 0
    assert recs.join(train, ["userId", "movieId"]).count() == 0


def test_rank_is_1_to_len_without_duplicates(model, train):
    recs = als_top_k(model, train.select("userId"), train, K, CANDIDATES)
    per_user = recs.groupBy("userId").agg(
        F.count("*").alias("n"), F.countDistinct("rank").alias("ranks"),
        F.countDistinct("movieId").alias("movies"), F.min("rank").alias("lo"), F.max("rank").alias("hi"))
    bad = per_user.filter("n != ranks OR n != movies OR lo != 1 OR hi != n OR n > 10")
    assert bad.count() == 0


def test_repeated_run_gives_same_order(train):
    users = train.select("userId")
    first = collect(als_top_k(fit_als(train), users, train, K, CANDIDATES))
    second = collect(als_top_k(fit_als(train), users, train, K, CANDIDATES))
    assert first == second


def test_equal_scores_are_ordered_by_movie_id(spark):
    cand = spark.createDataFrame([(1, 9, 1.0), (1, 3, 1.0), (1, 5, 2.0)],
                                 "userId INT, movieId INT, score DOUBLE")
    ranked = top_k(cand, 3, [F.desc("score"), F.asc("movieId")])
    assert [r["movieId"] for r in ranked.orderBy("rank").collect()] == [5, 3, 9]


def test_unknown_user_gets_fallback_list(spark, model, train):
    new_user = spark.createDataFrame([(999_999,)], "userId INT")
    pop = popularity_table(train, min_count=1)
    recs = recommend(model, new_user, train, pop, K, CANDIDATES, POOL).orderBy("rank").collect()
    assert [r["rank"] for r in recs] == list(range(1, K + 1))
    assert {r["source"] for r in recs} == {"popularity"}
    top = [r["movieId"] for r in pop.orderBy("pop_rank").limit(K).collect()]
    assert [r["movieId"] for r in recs] == top


def test_popularity_uses_count_then_avg_and_min_count(spark):
    train = spark.createDataFrame(
        [(1, 1, 3.0), (2, 1, 3.0), (1, 2, 5.0), (2, 2, 4.0), (3, 3, 5.0)],
        "userId INT, movieId INT, rating DOUBLE")
    pop = popularity_table(train, min_count=2).orderBy("pop_rank").collect()
    assert [r["movieId"] for r in pop] == [2, 1]   # equal counts -> higher avg first; movie 3 cut


def test_popularity_skips_seen_movies(spark, train):
    pop = popularity_table(train, min_count=1)
    users = train.select("userId").distinct()
    recs = popularity_top_k(users, train, pop, K, POOL)
    assert recs.join(train, ["userId", "movieId"]).count() == 0
    # The list is as long as possible: min(K, popular movies the user has not rated).
    n_pop = pop.count()
    expected = train.groupBy("userId").agg(F.least(F.lit(K), n_pop - F.count("*")).alias("n"))
    got = recs.groupBy("userId").agg(F.count("*").alias("n"))
    assert expected.exceptAll(got).count() == 0


def test_fill_keeps_als_order_without_duplicates(spark):
    als = spark.createDataFrame([(1, 50, 1, 4.9), (1, 7, 2, 4.5), (1, 60, 3, 4.1)],
                                "userId INT, movieId INT, rank INT, score DOUBLE")
    popular = spark.createDataFrame([(1, m, r, 0.0) for r, m in enumerate(range(1, 21), 1)],
                                    "userId INT, movieId INT, rank INT, score DOUBLE")
    recs = fill_with_popularity(als, popular, K).orderBy("rank").collect()
    movies = [r["movieId"] for r in recs]
    assert movies[:3] == [50, 7, 60]
    assert movies[3:] == [1, 2, 3, 4, 5, 6, 8]   # 7 is already in the ALS part
    assert len(set(movies)) == K
