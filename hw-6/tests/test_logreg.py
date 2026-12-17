import sys
from   pathlib import Path
import numpy   as     np
import pytest
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from   distributed_logreg import sigmoid, logloss_sum, local_stats, partition_stats, add, train
from   prepare_data       import build


@pytest.fixture(scope="module")
def spark():
    from pyspark.sql import SparkSession
    s = SparkSession.builder.master("local[2]").appName("hw06-tests").getOrCreate()
    yield s
    s.stop()


def test_sigmoid_extremes():
    p = sigmoid(np.array([-1000.0, -50.0, 0.0, 50.0, 1000.0]))
    assert np.all(np.isfinite(p))
    assert p[0] == 0.0 and p[-1] == 1.0 and p[2] == 0.5
    assert p[1] == pytest.approx(np.exp(-50), rel=1e-9)
    assert logloss_sum(np.array([1000.0]), np.array([0.0])) == pytest.approx(1000.0)


def test_gradient_finite_differences():
    rng = np.random.default_rng(0)
    X, y = rng.normal(size=(20, 3)), rng.integers(0, 2, 20).astype(float)
    w, b, h = rng.normal(size=3), 0.3, 1e-6
    gw, gb, _, _ = local_stats(X, y, w, b)
    for j in range(3):
        e = np.eye(3)[j] * h
        num = (logloss_sum(X @ (w + e) + b, y) - logloss_sum(X @ (w - e) + b, y)) / (2 * h)
        assert gw[j] == pytest.approx(num, rel=1e-5, abs=1e-6)
    num_b = (logloss_sum(X @ w + b + h, y) - logloss_sum(X @ w + b - h, y)) / (2 * h)
    assert gb == pytest.approx(num_b, rel=1e-5)


def test_one_step_reduces_loss():
    X = np.array([[1.0], [2.0], [-1.0], [-2.0]]); y = np.array([1.0, 1.0, 0.0, 0.0])
    w, b = np.zeros(1), 0.0
    gw, gb, loss0, n = local_stats(X, y, w, b)
    w1, b1 = w - 0.5 * gw / n, b - 0.5 * gb / n
    assert logloss_sum(X @ w1 + b1, y) < loss0


def test_partition_sum_equals_batch(spark):
    rng = np.random.default_rng(1)
    data = np.column_stack([rng.normal(size=(1000, 3)), rng.integers(0, 2, 1000)]).tolist()
    w, b = np.array([0.5, -0.2, 0.1]), 0.05
    rdd = spark.sparkContext.parallelize(data, 7)
    gw, gb, loss, n = rdd.mapPartitions(lambda r: partition_stats(r, w, b, 3, chunk=64)).treeReduce(add)
    a = np.array(data); bw, bb, bl, bn = local_stats(a[:, :3], a[:, 3], w, b)
    assert n == bn == 1000
    np.testing.assert_allclose(gw, bw, rtol=1e-10); assert gb == pytest.approx(bb)
    assert loss == pytest.approx(bl)


def test_split_and_init_reproducible(spark):
    split = {"train_lt": 70, "valid_lt": 85}
    a = build(spark, 5000, 3, split).select("id", "part").orderBy("id").collect()
    b = build(spark, 5000, 11, split).select("id", "part").orderBy("id").collect()
    assert a == b                                     # не зависит от числа разделов
    r1, r2 = np.random.default_rng(42).normal(0, .01, 5), np.random.default_rng(42).normal(0, .01, 5)
    np.testing.assert_array_equal(r1, r2)


def test_parts_disjoint(spark):
    df = build(spark, 20000, 4, {"train_lt": 70, "valid_lt": 85})
    assert df.count() == df.select("id").distinct().count()
    assert df.groupBy("id").agg({"part": "count"}).where("`count(part)` > 1").count() == 0
    ids = {p: set(r.id for r in df.where(df.part == p).select("id").collect()) for p in ("train", "valid", "test")}
    assert not (ids["train"] & ids["valid"] or ids["train"] & ids["test"] or ids["valid"] & ids["test"])


def test_nan_stops_training(spark):
    df = build(spark, 2000, 2, {"train_lt": 70, "valid_lt": 85})
    cfg = {"init_std": 0.01, "batch_fraction": 1.0, "max_iter": 5, "patience": 3, "min_delta": 0}
    with pytest.raises(FloatingPointError, match="Нечисловые|validation_loss=nan"):
        train(spark, df.where("part='train'"), df.where("part='valid'"),
              ["x1", "x2", "x3", "x4", "x5"], 1e308, 0.0, cfg, 42)
