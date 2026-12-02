"""Distributed K-Means (Lloyd) on PySpark without MLlib.

Each partition is cached as one numpy block. On every iteration the driver broadcasts k centers,
each partition returns k counts, k coordinate sums and k WCSS values (plus its farthest point for
the empty-cluster policy), and treeReduce merges these states. Points never leave the executors.
"""

import json
import time
from dataclasses import dataclass

import numpy as np
import pandas as pd
from pyspark import StorageLevel

from src.common import FEATURES, ROOT, all_finite, get_spark, load_config, load_prepared


@dataclass
class KMeansResult:
    centers: np.ndarray
    history: list
    stop_reason: str
    n: int
    init_seconds: float


def to_blocks(df, cols=FEATURES):
    """Cache every partition as one (ids, X) pair of numpy arrays."""
    if df.filter(~all_finite(cols)).limit(1).count():
        raise ValueError("input contains null, NaN or infinite values")

    def pack(rows):
        rows = list(rows)
        if rows:
            yield np.array([r[0] for r in rows], dtype=np.int64), np.array([r[1:] for r in rows], dtype=np.float64)

    return df.select("id", *cols).rdd.mapPartitions(pack).persist(StorageLevel.MEMORY_AND_DISK)


def sq_dist(X, C):
    return np.maximum((X * X).sum(1)[:, None] - 2 * X @ C.T + (C * C).sum(1), 0.0)


def assign(X, C):
    d2 = sq_dist(X, C)
    labels = d2.argmin(1)
    return labels, d2[np.arange(len(X)), labels]


def partition_state(X, C):
    """counts (k), coordinate sums (k x d), WCSS (k), and the point farthest from its center."""
    k = len(C)
    labels, d2 = assign(X, C)
    sums = np.stack([np.bincount(labels, X[:, j], k) for j in range(X.shape[1])], axis=1)
    far = d2.argmax()
    return np.bincount(labels, minlength=k), sums, np.bincount(labels, d2, k), d2[far], X[far]


def merge_states(a, b):
    far = a[3:] if a[3] >= b[3] else b[3:]
    return a[0] + b[0], a[1] + b[1], a[2] + b[2], *far


def step(blocks, centers):
    bc = blocks.context.broadcast(centers)
    state = blocks.map(lambda block: partition_state(block[1], bc.value)).treeReduce(merge_states)
    bc.destroy()
    return state


def cost(blocks, centers):
    return float(step(blocks, centers)[2].sum())


def top_points(blocks, m, keys):
    """The m points with the largest keys(partition_index, X); each partition sends only its own top m."""

    def local(i, it):
        for _, X in it:
            kv = keys(i, X)
            top = np.argsort(kv, kind="stable")[-m:]
            yield kv[top], X[top]

    def merge(a, b):
        kv, X = np.concatenate([a[0], b[0]]), np.vstack([a[1], b[1]])
        top = np.argsort(kv, kind="stable")[-m:]
        return kv[top], X[top]

    return blocks.mapPartitionsWithIndex(local).treeReduce(merge)[1]


def init_random(blocks, k, seed):
    """k distinct points chosen uniformly: the k largest uniform keys."""
    return top_points(blocks, k, lambda i, X: np.random.default_rng([seed, i]).random(len(X)))


def init_kmeans_pp(blocks, k, seed):
    """k-means++: every next center is drawn with probability ~ D(x)^2 (Efraimidis-Spirakis keys log(u)/w)."""
    centers = top_points(blocks, 1, lambda i, X: np.random.default_rng([seed, 0, i]).random(len(X)))
    for s in range(1, k):
        bc = blocks.context.broadcast(centers)

        def keys(i, X, s=s, bc=bc):
            w = sq_dist(X, bc.value).min(1)
            with np.errstate(divide="ignore"):
                return np.log(np.random.default_rng([seed, s, i]).random(len(X))) / w

        centers = np.vstack([centers, top_points(blocks, 1, keys)])
        bc.destroy()
    return centers


INITS = {"random": init_random, "k-means++": init_kmeans_pp}


def fit(blocks, k, max_iter=50, tol=1e-4, seed=0, init="k-means++", centers=None, wcss_rtol=1e-9):
    """Row i of the history holds WCSS of the centers used for assignment at iteration i (before the update)."""
    n = blocks.map(lambda block: len(block[0])).sum()
    if n == 0:
        raise ValueError("empty input")
    if k > n:
        raise ValueError(f"k={k} is larger than the number of points ({n})")

    start = time.perf_counter()
    centers = INITS[init](blocks, k, seed) if centers is None else np.array(centers, dtype=np.float64)
    init_seconds = time.perf_counter() - start
    history, stop_reason = [], "max_iter"
    for iteration in range(1, max_iter + 1):
        counts, sums, wcss, _, farthest = step(blocks, centers)
        if counts.sum() != n:
            raise RuntimeError(f"assigned {counts.sum()} points out of {n}")
        if history and wcss.sum() > history[-1]["wcss"] * (1 + wcss_rtol):
            raise RuntimeError(f"WCSS grew at iteration {iteration}")

        new = centers.copy()
        filled = counts > 0
        new[filled] = sums[filled] / counts[filled, None]
        empty = np.flatnonzero(~filled)
        if empty.size:  # policy: move one empty center to the worst-served point, the others wait a turn
            new[empty[0]] = farthest
        shift = float(np.linalg.norm(new - centers, axis=1).max())
        history.append(
            {
                "iteration": iteration,
                "wcss": float(wcss.sum()),
                "center_shift": shift,
                "elapsed_seconds": time.perf_counter() - start,
                "assigned": int(counts.sum()),
                "empty_clusters": int(empty.size),
            }
        )
        centers = new
        if shift <= tol:
            stop_reason = "converged"
            break
    return KMeansResult(centers, history, stop_reason, n, init_seconds)


def predict(df, centers, cols=FEATURES):
    bc = df.sparkSession.sparkContext.broadcast(centers)

    def run(batches):
        for pdf in batches:
            labels, d2 = assign(pdf[cols].to_numpy(np.float64), bc.value)
            yield pd.DataFrame({"id": pdf["id"], "cluster": labels.astype(np.int32), "sq_dist": d2})

    return df.mapInPandas(run, "id long, cluster int, sq_dist double")


def to_original_units(centers, scaler):
    out = []
    for row in centers:
        values = {}
        for x, (name, p) in zip(row, scaler.items(), strict=True):
            v = x * p["std"] + p["mean"]
            values[name] = round(float(np.expm1(v) if p["log1p"] else v), 4)
        out.append(values)
    return out


def main():
    cfg, data_cfg = load_config("kmeans.yaml"), load_config("data.yaml")
    paths = {k: ROOT / v for k, v in cfg["paths"].items()}
    spark = get_spark("kmeans", partitions=cfg["partitions"])
    df = load_prepared(spark, ROOT / data_cfg["paths"]["prepared"], cfg["partitions"])
    blocks = to_blocks(df)

    result = fit(blocks, **cfg["model"])
    pd.DataFrame(result.history).to_csv(paths["history"], index=False)

    counts, _, wcss, _, _ = step(blocks, result.centers)
    scaler = json.loads((ROOT / data_cfg["paths"]["profile"]).read_text(encoding="utf-8"))["scaler"]
    paths["centers"].write_text(
        json.dumps(
            {
                **cfg["model"],
                "n": result.n,
                "d": len(FEATURES),
                "partitions": blocks.getNumPartitions(),
                "iterations": len(result.history),
                "stop_reason": result.stop_reason,
                "wcss_final": float(wcss.sum()),
                "wcss_note": "history.csv row i: WCSS before update i; wcss_final: WCSS of the saved centers",
                "features": FEATURES,
                "cluster_sizes": counts.tolist(),
                "cluster_wcss": wcss.round(3).tolist(),
                "centers_scaled": result.centers.round(6).tolist(),
                "centers_original_units": to_original_units(result.centers, scaler),
            },
            indent=2,
        ),
        encoding="utf-8",
    )

    # partial states of every partition for the final centers: k numbers each, summing to the totals above
    bc = spark.sparkContext.broadcast(result.centers)
    parts = blocks.map(lambda b: partition_state(b[1], bc.value)[:3:2]).collect()
    paths["partial_states"].write_text(
        json.dumps(
            {
                "per_partition": [{"counts": c.tolist(), "wcss": w.round(3).tolist()} for c, w in parts],
                "merged_counts": counts.tolist(),
                "n": result.n,
                "counts_match": bool((sum(c for c, _ in parts) == counts).all() and counts.sum() == result.n),
            },
            indent=2,
        ),
        encoding="utf-8",
    )

    predict(df, result.centers).write.mode("overwrite").parquet(str(paths["predictions"]))
    print(f"{result.stop_reason} after {len(result.history)} iterations, WCSS {wcss.sum():.1f}")
    spark.stop()


if __name__ == "__main__":
    main()
