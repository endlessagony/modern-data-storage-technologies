"""График кривой обучения одной конфигурации из learning_curve.csv (исходные значения)."""
import csv
import matplotlib; matplotlib.use("Agg")
import matplotlib.pyplot as plt
from   evaluate import RESULTS, load_config

c    = load_config()["sgd"]["curve_config"]
rows = [r for r in csv.DictReader((RESULTS / "learning_curve.csv").open())
        if float(r["learning_rate"]) == c["learning_rate"] and float(r["l2"]) == c["l2"]]
it   = [int(r["iteration"]) for r in rows]
fig, ax = plt.subplots(1, 2, figsize=(10, 3.5))
ax[0].plot(it, [float(r["train_loss"]) for r in rows], label="train_loss (мини-пакет)")
ax[0].plot(it, [float(r["validation_loss"]) for r in rows], label="validation_loss")
ax[0].set_xlabel("iteration"); ax[0].legend()
ax[1].plot(it, [float(r["pr_auc"]) for r in rows], color="tab:green"); ax[1].set_title("valid PR-AUC")
ax[1].set_xlabel("iteration")
fig.suptitle(f"SGD: learning_rate={c['learning_rate']}, l2={c['l2']}")
fig.tight_layout(); fig.savefig(RESULTS / "learning_curve.png", dpi=120)
