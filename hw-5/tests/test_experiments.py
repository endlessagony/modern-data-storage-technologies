import numpy as np
import pandas as pd
from sklearn.metrics import adjusted_rand_score

from src.common import ROOT
from src.experiments import ari_from_table, fixed_sample


def test_ari_from_contingency_matches_sklearn():
    rng = np.random.default_rng(1)
    a, b = rng.integers(0, 4, 500), rng.integers(0, 5, 500)
    table = pd.crosstab(a, b).to_numpy()
    assert np.isclose(ari_from_table(table), adjusted_rand_score(a, b), rtol=1e-12)


def test_fixed_sample_is_not_empty_on_work_part(spark):
    # control ids all come from the work part, which is defined by another hash of the same id
    ids = pd.read_csv(ROOT / "tests/data/control.csv", usecols=["id"])
    share = fixed_sample(spark.createDataFrame(ids)).count() / len(ids)
    assert 0.04 < share < 0.06
