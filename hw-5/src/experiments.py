"""Tasks 4-6: initialisation, choice of k, comparison with Spark MLlib, measured structure for BIRCH/DBSCAN.

python -m src.experiments                # all stages in order
python -m src.experiments elbow select   # selected stages
"""

import argparse
import json
import subprocess
import sys
import threading
import time
from itertools import combinations

import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
import psutil
from matplotlib.ticker import MaxNLocator
from pyspark.ml.clustering import KMeans as SparkKMeans
from pyspark.ml.evaluation import ClusteringEvaluator
from pyspark.ml.feature import VectorAssembler
from pyspark.sql import functions as F
from sklearn.cluster import DBSCAN, Birch
from sklearn.metrics import adjusted_rand_score
from sklearn.neighbors import NearestNeighbors

from src.common import FEATURES, ROOT, get_spark, load_config, load_prepared
from src.kmeans import INITS, assign, fit, predict, to_blocks

CFG, DATA_CFG = load_config("kmeans.yaml"), load_config("data.yaml")
MODEL, EXP = CFG["model"], CFG["experiments"]
RESULTS = ROOT / "results"
BLUE, ORANGE, INK, MUTED = "#257de0", "#f47230", "#191919", "#666666"


def spark_and_data(app):
    spark = get_spark(app, partitions=CFG["partitions"])
    return spark, load_prepared(spark, ROOT / DATA_CFG["paths"]["prepared"], CFG["partitions"]).cache()


def fixed_sample(df):
    # own salt: the (id, seed) hash already defines the holdout split, so the work part has no low buckets of it
    bucket = F.pmod(F.xxhash64("id", F.lit("silhouette-sample")), F.lit(100))
    return df.filter(bucket < EXP["silhouette_sample_percent"])


def wcss(df, centers):
    return predict(df, centers).agg(F.sum("sq_dist")).first()[0]


def silhouette(df, centers):
    """Spark ClusteringEvaluator (squared Euclidean silhouette) for nearest-center labels."""
    labelled = df.join(predict(df, centers), "id")
    features = VectorAssembler(inputCols=FEATURES, outputCol="features").transform(labelled)
    return ClusteringEvaluator(predictionCol="cluster").evaluate(features)


def ari_from_table(table):
    pairs = lambda x: (x * (x - 1) / 2).sum()  # noqa: E731
    a, b, n = pairs(table.sum(1)), pairs(table.sum(0)), pairs(np.array([table.sum()]))
    expected = a * b / n
    return (pairs(table) - expected) / ((a + b) / 2 - expected)


def style(ax, title, xlabel, ylabel):
    ax.set_title(title, loc="left", color=INK, fontsize=11)
    ax.set_xlabel(xlabel, color=MUTED)
    ax.set_ylabel(ylabel, color=MUTED)
    ax.grid(axis="y", color="#e6e6e6", linewidth=0.8)
    ax.spines[["top", "right"]].set_visible(False)
    ax.tick_params(colors=MUTED)
    ax.xaxis.set_major_locator(MaxNLocator(integer=True))


def save(fig, name):
    fig.tight_layout()
    fig.savefig(RESULTS / "plots" / name, dpi=150)
    plt.close(fig)


def stage_elbow():
    spark, df = spark_and_data("elbow")
    blocks = to_blocks(df)
    rows, centers = [], {}
    for k in EXP["k_values"]:
        for seed in EXP["seeds"]:
            r = fit(blocks, k, MODEL["max_iter"], MODEL["tol"], seed, "k-means++")
            centers[f"{k}_{seed}"] = r.centers.tolist()
            rows.append(
                {
                    "k": k,
                    "seed": seed,
                    "wcss": wcss(df, r.centers),
                    "iterations": len(r.history),
                    "stop_reason": r.stop_reason,
                    "train_seconds": r.history[-1]["elapsed_seconds"],
                }
            )
            print(rows[-1])
    runs = pd.DataFrame(rows)
    runs.to_csv(RESULTS / "elbow_runs.csv", index=False)
    (RESULTS / "elbow_centers.json").write_text(json.dumps(centers), encoding="utf-8")

    table = runs.groupby("k")["wcss"].agg(["mean", "std", "min", "max"]).reset_index()
    table["drop_vs_previous_pct"] = (-table["mean"].pct_change() * 100).round(2)
    table.to_csv(RESULTS / "elbow.csv", index=False)
    spark.stop()


def stage_select():
    spark, df = spark_and_data("select")
    sample = fixed_sample(df).cache()
    centers = json.loads((RESULTS / "elbow_centers.json").read_text(encoding="utf-8"))
    runs, stability = [], []
    for k in EXP["k_candidates"]:
        labels = sample.select("id")
        for seed in EXP["seeds"]:
            c = np.array(centers[f"{k}_{seed}"])
            runs.append({"k": k, "seed": seed, "silhouette": silhouette(sample, c), "sample_rows": sample.count()})
            labels = labels.join(predict(sample, c).select("id", F.col("cluster").alias(f"s{seed}")), "id")
        labels = labels.cache()
        for a, b in combinations(EXP["seeds"], 2):
            counts = labels.groupBy(f"s{a}", f"s{b}").count().toPandas()  # k x k contingency table
            table = counts.pivot(index=f"s{a}", columns=f"s{b}", values="count").fillna(0).to_numpy()
            stability.append({"k": k, "seed_a": a, "seed_b": b, "ari": ari_from_table(table)})
        labels.unpersist()
    pd.DataFrame(runs).to_csv(RESULTS / "k_selection_runs.csv", index=False)
    pd.DataFrame(stability).to_csv(RESULTS / "k_stability.csv", index=False)
    elbow = pd.read_csv(RESULTS / "elbow_runs.csv")
    summary = (
        pd.DataFrame(runs)
        .groupby("k")["silhouette"]
        .agg(silhouette_mean="mean", silhouette_std="std")
        .join(pd.DataFrame(stability).groupby("k")["ari"].agg(ari_mean="mean", ari_min="min"))
        .join(elbow.groupby("k")["wcss"].agg(wcss_mean="mean", wcss_cv=lambda x: x.std() / x.mean()))
    )
    summary.reset_index().to_csv(RESULTS / "k_selection.csv", index=False)
    print(summary)
    spark.stop()


def stage_init():
    spark, df = spark_and_data("init")
    blocks = to_blocks(df)
    rows = []
    for init in INITS:
        for seed in EXP["seeds"]:
            r = fit(blocks, MODEL["k"], MODEL["max_iter"], MODEL["tol"], seed, init)
            rows.append(
                {
                    "init": init,
                    "seed": seed,
                    "wcss_start": r.history[0]["wcss"],
                    "wcss_final": wcss(df, r.centers),
                    "iterations": len(r.history),
                    "stop_reason": r.stop_reason,
                    "init_seconds": r.init_seconds,
                    "total_seconds": r.history[-1]["elapsed_seconds"],
                }
            )
            print(rows[-1])
    runs = pd.DataFrame(rows)
    runs.to_csv(RESULTS / "init_comparison.csv", index=False)
    runs.drop(columns=["seed", "stop_reason"]).groupby("init").agg(["mean", "std", "min", "max"]).round(3).to_csv(
        RESULTS / "init_summary.csv"
    )
    spark.stop()


def stage_interpret():
    spark = get_spark("interpret", partitions=CFG["partitions"])
    pred = spark.read.parquet(str(ROOT / CFG["paths"]["predictions"]))
    ts = F.timestamp_seconds(F.col("id") * 60)
    hours = pred.groupBy("cluster", F.hour(ts).alias("hour")).count().toPandas()
    hours.pivot(index="hour", columns="cluster", values="count").fillna(0).astype(int).to_csv(
        RESULTS / "cluster_hours.csv"
    )
    extra = (
        pred.groupBy("cluster")
        .agg(
            F.count("*").alias("size"),
            F.avg((F.hour(ts) < 6).cast("int")).alias("night_share"),
            F.avg(F.dayofweek(ts).isin(1, 7).cast("int")).alias("weekend_share"),
            F.sqrt(F.avg("sq_dist")).alias("rms_radius"),
        )
        .toPandas()
        .set_index("cluster")
        .sort_index()
    )
    extra["share"] = extra["size"] / extra["size"].sum()
    extra["peak_hour"] = hours.loc[hours.groupby("cluster")["count"].idxmax()].set_index("cluster")["hour"]
    centers = pd.DataFrame(json.loads((RESULTS / "centers.json").read_text(encoding="utf-8"))["centers_original_units"])
    extra.join(centers).round(4).to_csv(RESULTS / "cluster_profile.csv", index_label="cluster")
    print(extra.join(centers).round(3).to_string())
    spark.stop()


class PeakRss:
    """Peak resident memory of this process tree: Python driver, driver JVM and Python workers."""

    def __enter__(self):
        self.peak, self._stop = 0, threading.Event()
        self._thread = threading.Thread(target=self._watch, daemon=True)
        self._thread.start()
        return self

    def _watch(self):
        root = psutil.Process()
        while not self._stop.wait(0.05):
            procs = [root, *root.children(recursive=True)]
            total = 0
            for p in procs:
                try:
                    total += p.memory_info().rss
                except psutil.NoSuchProcess:
                    pass
            self.peak = max(self.peak, total)

    def __exit__(self, *exc):
        self._stop.set()
        self._thread.join()
        self.mb = self.peak / 2**20


def bench(impl):
    """One implementation in its own Spark application: a warm-up run, then seeds x repeats measured runs."""
    spark = get_spark(f"bench-{impl}", partitions=CFG["partitions"])
    path = ROOT / DATA_CFG["paths"]["prepared"]
    plan = [("warmup", EXP["seeds"][0], 0)] + [
        ("measured", s, r) for s in EXP["seeds"] for r in range(1, EXP["timing_repeats"] + 1)
    ]
    rows = []
    for kind, seed, repeat in plan:
        with PeakRss() as mem:
            t0 = time.perf_counter()
            df = load_prepared(spark, path, CFG["partitions"]).cache()
            n = df.count()
            if impl == "own":
                data = to_blocks(df)
            else:
                data = (
                    VectorAssembler(inputCols=FEATURES, outputCol="features")
                    .transform(df)
                    .select("id", "features")
                    .cache()
                )
            data.count()
            t1 = time.perf_counter()
            if impl == "own":
                result = fit(data, MODEL["k"], MODEL["max_iter"], MODEL["tol"], seed, "k-means++")
                centers, iterations = result.centers, len(result.history)
            else:
                model = SparkKMeans(k=MODEL["k"], seed=seed, maxIter=MODEL["max_iter"], tol=MODEL["tol"]).fit(data)
                centers, iterations = np.array(model.clusterCenters()), model.summary.numIter
            t2 = time.perf_counter()
            assigned = predict(df, centers) if impl == "own" else model.transform(data)
            assigned.write.format("noop").mode("overwrite").save()
            t3 = time.perf_counter()
        rows.append(
            {
                "impl": impl,
                "run": kind,
                "seed": seed,
                "repeat": repeat,
                "N": n,
                "d": len(FEATURES),
                "k": MODEL["k"],
                "partitions": df.rdd.getNumPartitions(),
                "max_iter": MODEL["max_iter"],
                "tol": MODEL["tol"],
                "init": "k-means++" if impl == "own" else "k-means||",
                "iterations": iterations,
                "prep_seconds": t1 - t0,
                "train_seconds": t2 - t1,
                "assign_seconds": t3 - t2,
                "wcss": wcss(df, centers),
                "silhouette": silhouette(fixed_sample(df), centers),
                "peak_rss_mb": mem.mb,
            }
        )
        print(rows[-1], flush=True)
        data.unpersist()
        df.unpersist()
    pd.DataFrame(rows).to_csv(RESULTS / f"raw_measurements_{impl}.csv", index=False)
    spark.stop()


def stage_mllib():
    for impl in ["own", "mllib"]:
        subprocess.run([sys.executable, "-m", "src.experiments", "--bench", impl], check=True, cwd=ROOT)
    parts = [RESULTS / f"raw_measurements_{impl}.csv" for impl in ["own", "mllib"]]
    raw = pd.concat([pd.read_csv(p) for p in parts])
    raw.to_csv(RESULTS / "raw_measurements.csv", index=False)
    for p in parts:
        p.unlink()

    measured = raw[raw["run"] == "measured"]
    summary = measured.groupby("impl", sort=False).agg(
        N=("N", "first"),
        d=("d", "first"),
        k=("k", "first"),
        partitions=("partitions", "first"),
        iterations_median=("iterations", "median"),
        iterations_min=("iterations", "min"),
        iterations_max=("iterations", "max"),
        wcss_mean=("wcss", "mean"),
        wcss_min=("wcss", "min"),
        wcss_max=("wcss", "max"),
        silhouette_mean=("silhouette", "mean"),
        silhouette_min=("silhouette", "min"),
        silhouette_max=("silhouette", "max"),
        prep_s_median=("prep_seconds", "median"),
        train_s_median=("train_seconds", "median"),
        train_s_min=("train_seconds", "min"),
        train_s_max=("train_seconds", "max"),
        assign_s_median=("assign_seconds", "median"),
        peak_rss_mb_median=("peak_rss_mb", "median"),
        peak_rss_mb_max=("peak_rss_mb", "max"),
        runs=("seed", "size"),
    )
    summary.round(4).to_csv(RESULTS / "mllib_summary.csv")
    print(summary.T)


def stage_structure():
    """Measurements on the 10k control set that drive the BIRCH / DBSCAN discussion in report.md."""
    X = pd.read_csv(ROOT / DATA_CFG["paths"]["control"])[FEATURES].to_numpy()
    centers = np.array(json.loads((RESULTS / "centers.json").read_text(encoding="utf-8"))["centers_scaled"])
    kmeans_labels = assign(X, centers)[0]
    min_pts = 2 * len(FEATURES)
    kdist = np.sort(NearestNeighbors(n_neighbors=min_pts).fit(X).kneighbors(X)[0][:, -1])
    curve = pd.DataFrame({"percentile": range(101), "k_distance": np.percentile(kdist, range(101))})
    curve.to_csv(RESULTS / "k_distance.csv", index=False)

    dbscan = []
    for q in [50, 75, 90, 95]:
        eps = float(np.percentile(kdist, q))
        labels = DBSCAN(eps=eps, min_samples=min_pts).fit_predict(X)
        dbscan.append(
            {
                "eps_percentile": q,
                "eps": eps,
                "min_pts": min_pts,
                "clusters": int(labels.max() + 1),
                "noise_share": float((labels == -1).mean()),
                "largest_cluster_share": float(np.bincount(labels[labels >= 0]).max() / len(labels)),
                "ari_vs_kmeans": adjusted_rand_score(kmeans_labels, labels),
            }
        )
    birch = []
    for threshold in [0.25, 0.5, 1.0, 1.5, 2.0]:
        t0 = time.perf_counter()
        model = Birch(threshold=threshold, n_clusters=MODEL["k"]).fit(X)
        birch.append(
            {
                "threshold": threshold,
                "subclusters": len(model.subcluster_centers_),
                "fit_seconds": time.perf_counter() - t0,
                "ari_vs_kmeans": adjusted_rand_score(kmeans_labels, model.labels_),
            }
        )
    pd.DataFrame(dbscan).to_csv(RESULTS / "dbscan_control.csv", index=False)
    pd.DataFrame(birch).to_csv(RESULTS / "birch_control.csv", index=False)
    print(pd.DataFrame(dbscan), pd.DataFrame(birch), sep="\n")


def scatter(runs, x, y, by, xlabel, title, name):
    fig, ax = plt.subplots(figsize=(6.5, 3.8))
    for color, (group, g) in zip([BLUE, ORANGE], runs.groupby(by, sort=False), strict=True):
        ax.scatter(g[x], g[y] / 1e6, s=40, color=color, edgecolor="white", linewidth=1.5, zorder=3, label=group)
    style(ax, title, xlabel, "итоговое WCSS, млн")
    ax.legend(frameon=False, fontsize=9)
    save(fig, name)


def stage_plots():
    """Every figure is drawn from a saved CSV, so the numbers on a plot and in its table are the same."""
    elbow = pd.read_csv(RESULTS / "elbow.csv")
    fig, ax = plt.subplots(figsize=(6.5, 3.8))
    ax.fill_between(
        elbow["k"],
        elbow["min"] / 1e6,
        elbow["max"] / 1e6,
        color=BLUE,
        alpha=0.18,
        linewidth=0,
        label="min-max по 5 seed",
    )
    ax.plot(
        elbow["k"], elbow["mean"] / 1e6, color=BLUE, linewidth=2, marker="o", markersize=5, label="среднее по 5 seed"
    )
    ax.axvline(MODEL["k"], color=MUTED, linestyle=":", linewidth=1)
    ax.annotate(
        f"выбрано k={MODEL['k']}",
        (MODEL["k"], elbow["max"].max() / 1e6),
        color=MUTED,
        fontsize=9,
        xytext=(4, -10),
        textcoords="offset points",
    )
    style(ax, "Кривая локтя, k-means++, N=1 844 717, d=8 (elbow.csv)", "k", "WCSS, млн")
    ax.legend(frameon=False, fontsize=9)
    save(fig, "elbow.png")

    runs = pd.read_csv(RESULTS / "init_comparison.csv")
    scatter(
        runs,
        "iterations",
        "wcss_final",
        "init",
        "итераций до остановки",
        f"Инициализация, 5 seed на каждую, k={MODEL['k']} (init_comparison.csv)",
        "init_comparison.png",
    )
    runs = pd.read_csv(RESULTS / "raw_measurements.csv").query("run == 'measured'")
    runs["impl"] = runs["impl"].map({"own": "PySpark без MLlib, k-means++", "mllib": "Spark MLlib, k-means||"})
    scatter(
        runs,
        "train_seconds",
        "wcss",
        "impl",
        "обучение, с",
        "Обучение и качество, 5 seed x 3 повтора (raw_measurements.csv)",
        "mllib_comparison.png",
    )

    history = pd.read_csv(RESULTS / "history.csv")
    fig, ax = plt.subplots(figsize=(6.5, 3.6))
    ax.plot(history["iteration"], history["wcss"] / 1e6, color=BLUE, linewidth=2, marker="o", markersize=4)
    style(ax, f"WCSS по итерациям основного запуска, k={MODEL['k']} (history.csv)", "итерация", "WCSS, млн")
    save(fig, "history.png")

    curve = pd.read_csv(RESULTS / "k_distance.csv")
    fig, ax = plt.subplots(figsize=(6.5, 3.6))
    ax.plot(curve["percentile"], curve["k_distance"], color=BLUE, linewidth=2)
    style(ax, "Расстояние до 16-го соседа, контрольный набор 10 000 (k_distance.csv)", "процентиль точек", "k-distance")
    save(fig, "k_distance.png")


STAGES = {
    "elbow": stage_elbow,
    "select": stage_select,
    "init": stage_init,
    "interpret": stage_interpret,
    "mllib": stage_mllib,
    "structure": stage_structure,
    "plots": stage_plots,
}

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("stages", nargs="*", choices=list(STAGES))
    parser.add_argument("--bench", choices=["own", "mllib"])
    args = parser.parse_args()
    if args.bench:
        bench(args.bench)
    for name in [] if args.bench else args.stages or STAGES:
        print(f"== {name}", flush=True)
        STAGES[name]()
