import hashlib
import json

import numpy as np
import pandas as pd
import pytest
from sklearn.cluster import KMeans

from src.common import FEATURES, ROOT
from src.kmeans import INITS, cost, fit, predict, step, to_blocks

RNG = np.random.default_rng(0)
TWO_BLOBS = np.vstack([RNG.normal(-10, 1, (300, 3)), RNG.normal(10, 1, (300, 3))])


def test_one_obvious_cluster(make_blocks):
    X = RNG.normal(5, 1, (500, 3))
    blocks = make_blocks(X)
    result = fit(blocks, k=1, seed=1)
    np.testing.assert_allclose(result.centers[0], X.mean(0), atol=1e-12)
    assert cost(blocks, result.centers) == pytest.approx(((X - X.mean(0)) ** 2).sum(), rel=1e-12)
    assert result.stop_reason == "converged" and len(result.history) == 2


@pytest.mark.parametrize("init", INITS)
def test_two_separated_clusters(make_blocks, init):
    result = fit(make_blocks(TWO_BLOBS), k=2, seed=3, init=init)
    centers = result.centers[np.argsort(result.centers[:, 0])]
    np.testing.assert_allclose(centers, [TWO_BLOBS[:300].mean(0), TWO_BLOBS[300:].mean(0)], atol=1e-12)


@pytest.mark.parametrize("init", INITS)
def test_identical_points(make_blocks, init):
    blocks = make_blocks(np.full((50, 4), 2.5))
    result = fit(blocks, k=3, seed=0, init=init)
    assert np.isfinite(result.centers).all()
    np.testing.assert_allclose(result.centers, 2.5)
    assert cost(blocks, result.centers) == pytest.approx(0, abs=1e-9)
    assert result.stop_reason == "converged"
    assert all(row["assigned"] == 50 for row in result.history)


def test_empty_input(make_blocks):
    with pytest.raises(ValueError, match="empty input"):
        fit(make_blocks(np.empty((0, 3))), k=2)


def test_cluster_without_points_is_reseeded(make_blocks):
    start = [[-10, -10, -10], [10, 10, 10], [1000, 1000, 1000]]
    result = fit(make_blocks(TWO_BLOBS), k=3, centers=start, tol=0)
    first = result.history[0]
    assert first["empty_clusters"] == 1 and first["assigned"] == len(TWO_BLOBS)
    # the empty center jumps to the point farthest from its center, i.e. onto the data
    assert np.abs(result.centers).max() < 20
    assert all(row["empty_clusters"] == 0 for row in result.history[1:])
    counts = step(make_blocks(TWO_BLOBS), result.centers)[0]
    assert counts.sum() == len(TWO_BLOBS) and (counts > 0).all()


@pytest.mark.parametrize("bad", [np.nan, np.inf, -np.inf])
def test_non_finite_input_is_rejected(make_blocks, bad):
    X = RNG.normal(size=(20, 3))
    X[7, 1] = bad
    with pytest.raises(ValueError, match="NaN or infinite"):
        make_blocks(X)


@pytest.fixture(scope="module")
def control():
    return pd.read_csv(ROOT / "tests/data/control.csv")


def test_control_set_checksum(control):
    profile = json.loads((ROOT / "results/data_profile.json").read_text(encoding="utf-8"))
    digest = hashlib.sha256((ROOT / "tests/data/control.csv").read_bytes()).hexdigest()
    assert digest == profile["control_set"]["sha256"]
    assert control.shape == (10_000, 1 + len(FEATURES)) and control["id"].is_unique


def test_local_and_distributed_match(make_df, control):
    X = control[FEATURES].to_numpy()
    start = X[[0, 1000, 2000, 3000, 4000, 5000]]
    df, cols = make_df(X)
    blocks = to_blocks(df, cols)

    # one step against plain numpy
    counts, sums, wcss, _, _ = step(blocks, start)
    d2 = ((X[:, None, :] - start[None]) ** 2).sum(-1)
    labels = d2.argmin(1)
    np.testing.assert_array_equal(counts, np.bincount(labels, minlength=6))
    np.testing.assert_allclose(sums, [X[labels == j].sum(0) for j in range(6)], rtol=1e-10)
    assert wcss.sum() == pytest.approx(d2.min(1).sum(), rel=1e-10)

    # full Lloyd run against scikit-learn with the same start
    local = KMeans(6, init=start, n_init=1, max_iter=300, tol=0, algorithm="lloyd").fit(X)
    result = fit(blocks, k=6, centers=start, max_iter=300, tol=0)
    np.testing.assert_allclose(result.centers, local.cluster_centers_, atol=1e-9)
    assert cost(blocks, result.centers) == pytest.approx(local.inertia_, rel=1e-9)
    pred = predict(df, result.centers, cols).toPandas().sort_values("id")
    np.testing.assert_array_equal(pred["cluster"], local.labels_)


def test_history_contract(make_blocks, control):
    blocks = make_blocks(control[FEATURES].to_numpy())
    history = pd.DataFrame(fit(blocks, k=5, seed=7, max_iter=100).history)
    assert {"iteration", "wcss", "center_shift", "elapsed_seconds"} <= set(history.columns)
    assert (history["assigned"] == len(control)).all()
    assert (history["wcss"].diff().dropna() <= 1e-9 * history["wcss"].iloc[0]).all()


@pytest.mark.parametrize("init", INITS)
def test_same_seed_same_result(make_blocks, control, init):
    blocks = make_blocks(control[FEATURES].to_numpy())
    a, b = (fit(blocks, k=5, seed=11, init=init) for _ in range(2))
    np.testing.assert_array_equal(a.centers, b.centers)
    assert [r["wcss"] for r in a.history] == [r["wcss"] for r in b.history]
    assert not np.array_equal(INITS[init](blocks, 5, 11), INITS[init](blocks, 5, 12))
