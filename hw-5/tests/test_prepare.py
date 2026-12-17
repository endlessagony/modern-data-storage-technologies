import numpy as np
import pandas as pd
import pytest

from src.common import FEATURES
from src.prepare_data import clean, fit_scaler, scale, split


@pytest.fixture
def raw(spark):
    rows = np.abs(np.random.default_rng(0).normal(5, 2, (6, len(FEATURES))))
    rows[1, 0], rows[2, 3], rows[3, 6] = np.nan, np.inf, -np.inf
    pdf = pd.DataFrame(rows, columns=FEATURES).assign(id=np.arange(6))
    pdf.loc[4, "voltage"] = None
    pdf.loc[5, "sub_metering_rest"] = -0.2
    return spark.createDataFrame(pdf)


def test_clean_drops_non_finite_and_clips_rest(raw):
    out = clean(raw).toPandas().sort_values("id")
    assert out["id"].tolist() == [0, 5]
    assert out["sub_metering_rest"].iloc[1] == 0.0


def test_scaler_uses_work_part_only(spark):
    pdf = pd.DataFrame({c: np.arange(1000, dtype=float) for c in FEATURES}).assign(id=np.arange(1000))
    df = split(spark.createDataFrame(pdf), seed=42, holdout_percent=10)
    df = df.withColumn("voltage", df.voltage + (df.part == "holdout").cast("double") * 1e6)  # poison holdout only
    work = df.filter("part = 'work'")
    params = fit_scaler(work, [0.0, 1.0], log_columns=[])
    assert params["voltage"]["hi"] < 1000
    scaled = scale(work, params).toPandas()
    np.testing.assert_allclose(scaled[FEATURES].mean(), 0, atol=1e-9)
    np.testing.assert_allclose(scaled[FEATURES].std(), 1, atol=1e-9)
