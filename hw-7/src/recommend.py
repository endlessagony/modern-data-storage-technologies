"""Task 3 and 5: ALS top-k without seen movies, popularity baseline and fallback.

Running the module builds test-time lists for every test user:
results/top10.parquet (ALS), top10_popularity.parquet, top10_hybrid.parquet.
"""
import logging

from pyspark.ml.recommendation import ALSModel
from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

from src.common import ROOT, cfg_path, get_spark, load_config, read_json, timed, write_json

log = logging.getLogger(__name__)

PAIR = ["userId", "movieId"]


def top_k(candidates: DataFrame, k: int, order: list[Column]) -> DataFrame:
    """Number candidates per user by `order` (must be a total order) and keep the first k."""
    by_user = Window.partitionBy("userId").orderBy(*order)
    return (candidates.withColumn("rank", F.row_number().over(by_user))
            .filter(F.col("rank") <= k))


def als_top_k(model: ALSModel, users: DataFrame, history: DataFrame,
              k: int, n_candidates: int) -> DataFrame:
    """Oversized ALS list -> drop movies from history -> stable order -> first k.

    Equal scores are ordered by movieId, so the order does not depend on partitioning.
    Users without a trained factor get no rows; users with < k unseen candidates get a short list.
    """
    candidates = (
        model.recommendForUserSubset(users.select("userId").distinct(), n_candidates)
        .select("userId", F.explode("recommendations").alias("rec"))
        .select("userId", F.col("rec.movieId").alias("movieId"),
                F.col("rec.rating").cast("double").alias("score"))
        .join(history.select(*PAIR), PAIR, "left_anti")
    )
    return (top_k(candidates, k, [F.desc("score"), F.asc("movieId")])
            .select("userId", "movieId", "rank", "score"))


def popularity_table(train: DataFrame, min_count: int) -> DataFrame:
    """Train-only popularity: number of ratings, then avg_rating, then movieId as last tie key."""
    order = Window.orderBy(F.desc("n_ratings"), F.desc("avg_rating"), F.asc("movieId"))
    return (train.groupBy("movieId")
            .agg(F.count(F.lit(1)).alias("n_ratings"), F.avg("rating").alias("avg_rating"))
            .filter(F.col("n_ratings") >= min_count)
            .withColumn("pop_rank", F.row_number().over(order)))


def popularity_top_k(users: DataFrame, history: DataFrame, popularity: DataFrame,
                     k: int, pool: int) -> DataFrame:
    """First k popular movies the user has not rated.

    A user who has seen s movies of the pool needs at most the top s + k of it,
    so only those candidates are generated instead of the full users x pool product.
    """
    top = F.broadcast(popularity.filter(F.col("pop_rank") <= pool)
                      .select("movieId", "pop_rank", "n_ratings"))
    seen_in_pool = (history.join(top.select("movieId"), "movieId")
                    .groupBy("userId").agg(F.count(F.lit(1)).alias("n_seen")))
    candidates = (
        users.select("userId").distinct()
        .join(seen_in_pool, "userId", "left").fillna(0, ["n_seen"])
        .join(top, F.col("pop_rank") <= F.col("n_seen") + k)
        .join(history.select(*PAIR), PAIR, "left_anti")
        .withColumn("score", F.col("n_ratings").cast("double"))
    )
    return (top_k(candidates, k, [F.asc("pop_rank")])
            .select("userId", "movieId", "rank", "score"))


def fill_with_popularity(als: DataFrame, popular: DataFrame, k: int) -> DataFrame:
    """Keep the ALS list in its order and append unseen popular movies up to k, no duplicates.

    `popular` must hold at least 2k unseen movies per user: up to k of them can repeat ALS items.
    """
    extra = popular.join(als.select(*PAIR), PAIR, "left_anti")
    both = (
        als.select(*PAIR, "score", F.lit("als").alias("source"),
                   F.lit(0).alias("prio"), F.col("rank").alias("src_rank"))
        .unionByName(extra.select(*PAIR, F.lit(None).cast("double").alias("score"),
                                  F.lit("popularity").alias("source"),
                                  F.lit(1).alias("prio"), F.col("rank").alias("src_rank")))
    )
    return (top_k(both, k, [F.asc("prio"), F.asc("src_rank")])
            .select("userId", "movieId", "rank", "score", "source"))


def recommend(model: ALSModel, users: DataFrame, history: DataFrame, popularity: DataFrame,
              k: int, n_candidates: int, pool: int) -> DataFrame:
    """Full system: ALS list completed by popularity; a new user gets the popularity list."""
    als = als_top_k(model, users, history, k, n_candidates)
    popular = popularity_top_k(users, history, popularity, 2 * k, pool)
    return fill_with_popularity(als, popular, k)


def list_lengths(recs: DataFrame, users: DataFrame, k: int) -> dict:
    """How many users got a full list, a short list or nothing."""
    lengths = (users.select("userId").distinct()
               .join(recs.groupBy("userId").agg(F.count(F.lit(1)).alias("len")), "userId", "left")
               .fillna(0, ["len"]))
    row = lengths.agg(
        F.count(F.lit(1)).alias("users"),
        F.sum(F.when(F.col("len") == k, 1).otherwise(0)).alias("full_list"),
        F.sum(F.when((F.col("len") > 0) & (F.col("len") < k), 1).otherwise(0)).alias("short_list"),
        F.sum(F.when(F.col("len") == 0, 1).otherwise(0)).alias("no_list"),
    ).first()
    return row.asDict()


def main() -> None:
    cfg = load_config()
    spark = get_spark(cfg, "hw07-recommend")
    results = cfg_path(cfg, "results")
    k, pool = cfg["k"], cfg["popularity"]["pool"]
    selected = read_json(results / "selected_config.json")  # exists only after tuning on valid

    split = spark.read.parquet(str(cfg_path(cfg, "split")))
    train = split.filter(F.col("part") == "train").cache()
    # Everything the user rated before the test period is already seen.
    history = split.filter(F.col("part") != "test").select(*PAIR).cache()
    users = split.filter(F.col("part") == "test").select("userId").distinct().cache()
    users.count(), history.count()
    model = ALSModel.load(str(ROOT / selected["model_path"]))

    popularity, pop_table_s = timed(popularity_table(train, cfg["popularity"]["min_count"]))
    als, als_s = timed(als_top_k(model, users, history, k, cfg["als"]["candidates"]))
    popular, pop_s = timed(popularity_top_k(users, history, popularity, 2 * k, pool))
    hybrid, merge_s = timed(fill_with_popularity(als, popular, k))
    popular_k = popular.filter(F.col("rank") <= k)

    for name, df in [("top10", als), ("top10_popularity", popular_k), ("top10_hybrid", hybrid)]:
        df.orderBy("userId", "rank").coalesce(1).write.mode("overwrite").parquet(str(results / f"{name}.parquet"))

    # Examples for the report: a short ALS list and a brand-new user.
    short_user = (als.groupBy("userId").count().filter(F.col("count") < k)
                  .agg(F.min("userId")).first()[0])
    new_user = split.agg(F.max("userId")).first()[0] + 1
    new_users = spark.createDataFrame([(new_user,)], "userId INT")
    new_list = recommend(model, new_users, history, popularity, k, cfg["als"]["candidates"], pool)

    def rows(df):
        return [r.asDict() for r in df.orderBy("rank").collect()]

    # A user with the shortest history: which popular movies were removed as seen.
    rare_user, rare_n = (history.groupBy("userId").count()
                         .orderBy("count", "userId").first())
    seen_popular = rows(popularity.filter(F.col("pop_rank") <= 2 * k)
                        .join(history.filter(F.col("userId") == rare_user), "movieId")
                        .withColumnRenamed("pop_rank", "rank").select("movieId", "rank"))

    write_json(results / "recommend_summary.json", {
        "test_users": users.count(),
        "seen_history": "train + valid ratings of the user (everything before test)",
        "seconds": {
            "als": als_s,
            "popularity": pop_table_s + pop_s,
            "hybrid": als_s + pop_table_s + pop_s + merge_s,
            "parts": {"popularity_table": pop_table_s, "popularity_lists_2k": pop_s,
                      "merge": merge_s},
        },
        "list_lengths": {"als": list_lengths(als, users, k),
                         "popularity": list_lengths(popular_k, users, k),
                         "hybrid": list_lengths(hybrid, users, k)},
        "popularity_top20": rows(popularity.filter(F.col("pop_rank") <= 20)
                                 .withColumnRenamed("pop_rank", "rank")),
        "example_short_als_user": None if short_user is None else {
            "userId": short_user,
            "als": rows(als.filter(F.col("userId") == short_user)),
            "hybrid": rows(hybrid.filter(F.col("userId") == short_user)),
        },
        "example_rare_history_user": {
            "userId": rare_user, "history_size": rare_n,
            "seen_among_top20_popular": seen_popular,
            "popularity": rows(popular_k.filter(F.col("userId") == rare_user)),
            "hybrid": rows(hybrid.filter(F.col("userId") == rare_user)),
        },
        "example_new_user": {"userId": new_user, "hybrid": rows(new_list)},
    })
    log.info("Lists saved to %s", results)
    spark.stop()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    main()
