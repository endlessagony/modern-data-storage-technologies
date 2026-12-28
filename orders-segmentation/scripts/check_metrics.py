"""Независимая проверка SSE и силуэта в numpy по опубликованным клиентам и центрам."""

import numpy as np
import psycopg2

AS_OF = "2026-10-01"

with psycopg2.connect("") as conn, conn.cursor() as cur:
    cur.execute(
        "SELECT recency_days, frequency, monetary_rub FROM mart.customer_segments WHERE as_of = %s", (AS_OF,)
    )
    x = np.array(cur.fetchall(), dtype=float)
    cur.execute(
        "SELECT k, sse, silhouette, params FROM mart.model_results WHERE as_of = %s ORDER BY k", (AS_OF,)
    )
    models = cur.fetchall()

z = (x - x.mean(axis=0)) / x.std(axis=0, ddof=1)
# shortcut: матрица всех пар занимает n^2 памяти, для десятков тысяч клиентов считать блоками
pairs = ((z[:, None] - z[None]) ** 2).sum(axis=2)
rows = np.arange(len(z))


def assign(centers: np.ndarray) -> np.ndarray:
    return ((z[:, None] - centers) ** 2).sum(axis=2).argmin(axis=1)


def silhouette(labels: np.ndarray, k: int) -> float:
    sizes = np.bincount(labels)
    sums = np.stack([pairs[:, labels == i].sum(axis=1) for i in range(k)], axis=1)
    own = sums[rows, labels] / (sizes[labels] - 1)
    other = sums / sizes
    other[rows, labels] = np.inf
    nearest = other.min(axis=1)
    return ((nearest - own) / np.maximum(own, nearest)).mean()


for k, spark_sse, spark_silhouette, params in models:
    centers = np.array(params["centers_scaled"])
    labels = assign(centers)
    sse = ((z - centers[labels]) ** 2).sum()
    score = silhouette(labels, k)
    assert np.isclose(sse, spark_sse, rtol=1e-9) and np.isclose(score, spark_silhouette, rtol=1e-9)

    # Ещё 100 шагов Ллойда: показывает, повлиял ли лимит maxIter
    final = labels
    for _ in range(100):
        final = assign(np.array([z[final == i].mean(axis=0) for i in range(k)]))
    moved = int((final != labels).sum())
    print(f"k={k} SSE: Spark {spark_sse:.6f}, numpy {sse:.6f}; "
          f"силуэт: Spark {spark_silhouette:.6f}, numpy {score:.6f}; "
          f"сменили сегмент после 100 дополнительных итераций: {moved}")
