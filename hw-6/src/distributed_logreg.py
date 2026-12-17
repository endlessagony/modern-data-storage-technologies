"""Логистическая регрессия: синхронный мини-пакетный SGD с объединением градиентов по разделам.

Функция потерь: L(w,b) = (1/n) * sum logloss(y_i, sigmoid(w·x_i + b)) + (l2/2) * ||w||^2
(смещение b не регуляризуется).
"""
import csv, json, time
import numpy as np
from   evaluate import RESULTS, load_config, get_spark, load_parts, resources, log_time, \
                       save_predictions, update_json

BINS = 1000   # гистограмма вероятностей для PR-AUC на проверочной части (размер не зависит от N)


def sigmoid(z):
    e = np.exp(-np.abs(z))                       # exp от неположительного аргумента не переполняется
    return np.where(z >= 0, 1.0 / (1.0 + e), e / (1.0 + e))


def logloss_sum(z, y):
    # log(1+exp(-|z|)) + max(z,0) - y*z  — устойчивая запись -[y log p + (1-y) log(1-p)]
    return float(np.sum(np.log1p(np.exp(-np.abs(z))) + np.maximum(z, 0) - y * z))


def local_stats(X, y, w, b):
    """Суммы по блоку: (grad_w, grad_b, loss, n). Размер результата d+3."""
    z = X @ w + b
    r = sigmoid(z) - y
    return X.T @ r, float(r.sum()), logloss_sum(z, y), len(y)


def partition_stats(rows, w, b, d, chunk=50_000):
    gw, gb, loss, n, buf = np.zeros(d), 0.0, 0.0, 0, []
    def flush():
        nonlocal gw, gb, loss, n
        a = np.asarray(buf, dtype=float)
        s = local_stats(a[:, :d], a[:, d], w, b)
        gw, gb, loss, n = gw + s[0], gb + s[1], loss + s[2], n + s[3]
        buf.clear()
    for row in rows:
        buf.append(row)
        if len(buf) == chunk: flush()
    if buf: flush()
    yield gw, gb, loss, n                       # одна компактная запись на раздел


def partition_hist(rows, w, b, d):
    pos, neg, loss, n = np.zeros(BINS), np.zeros(BINS), 0.0, 0
    a = np.asarray(list(rows), dtype=float)
    if len(a):
        z = a[:, :d] @ w + b
        y = a[:, d]
        idx = np.minimum((sigmoid(z) * BINS).astype(int), BINS - 1)
        pos += np.bincount(idx[y == 1], minlength=BINS)
        neg += np.bincount(idx[y == 0], minlength=BINS)
        loss, n = logloss_sum(z, y), len(y)
    yield pos, neg, loss, n


def add(a, b):
    return tuple(x + y for x, y in zip(a, b))


def pr_auc_from_hist(pos, neg):
    tp, fp = np.cumsum(pos[::-1]), np.cumsum(neg[::-1])   # порог идёт от высокой вероятности вниз
    prec, rec = tp / np.maximum(tp + fp, 1), tp / max(pos.sum(), 1)
    return float(np.sum(np.diff(np.concatenate([[0], rec])) * prec))


def check_finite(w, b, it, extra=""):
    if not (np.all(np.isfinite(w)) and np.isfinite(b)):
        raise FloatingPointError(f"Нечисловые параметры на итерации {it}: w={w}, b={b}. {extra}"
                                 " Уменьшите learning_rate или проверьте признаки.")


def evaluate_split(rdd, w, b, d, l2):
    pos, neg, loss, n = rdd.mapPartitions(lambda it: partition_hist(it, w, b, d)).treeReduce(add)
    return loss / n + 0.5 * l2 * float(w @ w), pr_auc_from_hist(pos, neg)


def train(spark, train_df, valid_df, features, lr, l2, sc_cfg, seed):
    d   = len(features)
    rng = np.random.default_rng(seed)
    w, b = rng.normal(0, sc_cfg["init_std"], d), 0.0         # явная инициализация
    tr  = train_df.select(*features, "label").rdd
    va  = valid_df.select(*features, "label").rdd
    best, bad, history, t0, reason = (np.inf, None, None), 0, [], time.perf_counter(), "max_iter"
    for it in range(1, sc_cfg["max_iter"] + 1):
        bw    = spark.sparkContext.broadcast((w, b))         # передаём только d+1 чисел
        batch = tr.sample(False, sc_cfg["batch_fraction"], seed=seed + it)
        gw, gb, loss, n = batch.mapPartitions(
            lambda rows: partition_stats(rows, bw.value[0], bw.value[1], d)).treeReduce(add)
        bw.unpersist()
        gw, gb = gw / n + l2 * w, gb / n                      # нормировка по числу объектов + L2
        w, b   = w - lr * gw, b - lr * gb
        check_finite(w, b, it, f"train_loss={loss / n}")
        train_loss = loss / n + 0.5 * l2 * float(w @ w)       # потеря мини-пакета до шага
        val_loss, val_pr = evaluate_split(va, w, b, d, l2)
        if not np.isfinite(val_loss):
            raise FloatingPointError(f"validation_loss={val_loss} на итерации {it}")
        history.append({"iteration": it, "train_loss": train_loss, "validation_loss": val_loss,
                        "pr_auc": val_pr, "elapsed_seconds": time.perf_counter() - t0})
        if val_loss < best[0] - sc_cfg["min_delta"]:
            best, bad = (val_loss, w.copy(), b), 0
        else:
            bad += 1
            if bad >= sc_cfg["patience"]:
                reason = f"early_stopping: {bad} итераций без улучшения validation_loss"
                break
    return best[1], best[2], history, reason


def predict_df(df, features, w, b):
    from pyspark.sql import functions as F
    z = sum(F.col(f) * float(wi) for f, wi in zip(features, w)) + F.lit(float(b))
    # устойчивая сигмоида в Spark SQL
    p = F.when(z >= 0, 1 / (1 + F.exp(-z))).otherwise(F.exp(z) / (1 + F.exp(z)))
    return df.select("id", "label", p.alias("p1"))


def main():
    cfg, sc = load_config(), load_config()["sgd"]
    spark   = get_spark(cfg, "hw06-sgd")
    parts   = load_parts(spark, cfg)
    res, feats = resources(spark, cfg), cfg["features"]
    runs, curves, t_tune = [], [], time.perf_counter()
    for lr in sc["learning_rates"]:
        for l2 in sc["l2"]:
            t0 = time.perf_counter()
            try:
                w, b, hist, reason = train(spark, parts["train"], parts["valid"], feats, lr, l2, sc, cfg["seed"])
            except FloatingPointError as e:
                w, b, hist, reason = None, None, [], f"diverged: {e}"
            best = min(hist, key=lambda h: h["validation_loss"]) if hist else {}
            runs.append({"learning_rate": lr, "l2": l2, "iterations": len(hist), "stop_reason": reason,
                         "best_iteration": best.get("iteration"),
                         "validation_loss": best.get("validation_loss"),
                         "validation_pr_auc": best.get("pr_auc"),
                         "fit_seconds": round(time.perf_counter() - t0, 2),
                         "w": None if w is None else [round(x, 5) for x in w], "b": b})
            curves += [{"learning_rate": lr, "l2": l2, **h} for h in hist]
            print(runs[-1])
    log_time("custom_sgd", "tuning", 1, time.perf_counter() - t_tune, res)
    with (RESULTS / "sgd_experiments.csv").open("w", newline="") as f:
        wr = csv.DictWriter(f, fieldnames=runs[0].keys()); wr.writeheader(); wr.writerows(runs)
    with (RESULTS / "learning_curve.csv").open("w", newline="") as f:
        wr = csv.DictWriter(f, fieldnames=curves[0].keys()); wr.writeheader(); wr.writerows(curves)
    ok   = [r for r in runs if r["validation_pr_auc"] is not None]
    pick = max(ok, key=lambda r: (round(r["validation_pr_auc"], 4), -r["validation_loss"]))
    # повторы финального обучения и прогноза для медианы времени
    for rep in range(1, cfg["repeats"] + 1):
        t0 = time.perf_counter()
        w, b, _, _ = train(spark, parts["train"], parts["valid"], feats,
                           pick["learning_rate"], pick["l2"], sc, cfg["seed"])
        log_time("custom_sgd", "fit", rep, time.perf_counter() - t0, res)
        t0 = time.perf_counter()
        pred = predict_df(parts["test"], feats, w, b).cache(); pred.count()
        log_time("custom_sgd", "predict", rep, time.perf_counter() - t0, res)
    save_predictions(pred, "custom_sgd")
    update_json(RESULTS / "model_params.json", "custom_sgd", {
        "learning_rate": pick["learning_rate"], "l2": pick["l2"], "batch_fraction": sc["batch_fraction"],
        "patience": sc["patience"], "best_iteration": pick["best_iteration"],
        "features": feats, "w": [float(x) for x in w], "b": float(b)})
    print("selected:", pick)


if __name__ == "__main__":
    main()
