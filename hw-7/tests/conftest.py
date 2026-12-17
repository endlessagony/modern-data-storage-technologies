import pytest
from pyspark.ml.recommendation import ALS
from pyspark.sql import SparkSession


@pytest.fixture(scope="session")
def spark(tmp_path_factory):
    session = (SparkSession.builder.master("local[1]").appName("hw07-tests")
               .config("spark.sql.shuffle.partitions", 2)
               .config("spark.ui.enabled", "false")
               .getOrCreate())
    session.sparkContext.setLogLevel("ERROR")
    session.sparkContext.setCheckpointDir(str(tmp_path_factory.mktemp("checkpoints")))
    yield session
    session.stop()


@pytest.fixture(scope="session")
def ratings(spark):
    """40 users x 30 movies, deterministic ratings; users rate different movie subsets."""
    rows = [(u, m, float((u * 7 + m * 3) % 5 + 1), 1_000 + m // 2)  # m // 2 gives equal timestamps
            for u in range(1, 41) for m in range(1, 31) if (u + m) % 3 != 0]
    return spark.createDataFrame(rows, "userId INT, movieId INT, rating DOUBLE, timestamp LONG")


def fit_als(train):
    return ALS(userCol="userId", itemCol="movieId", ratingCol="rating", rank=4, maxIter=5,
               regParam=0.1, seed=42, implicitPrefs=False, coldStartStrategy="drop").fit(train)


@pytest.fixture(scope="session")
def train(ratings):
    return ratings.filter("movieId <= 24").cache()


@pytest.fixture(scope="session")
def model(train):
    return fit_als(train)
