import numpy as np
import pandas as pd
import pytest

from src.common import get_spark
from src.kmeans import to_blocks


@pytest.fixture(scope="session")
def spark():
    session = get_spark("tests", partitions=4)
    yield session
    session.stop()


@pytest.fixture
def make_df(spark):
    def make(X, partitions=4):
        cols = [f"x{j}" for j in range(X.shape[1])]
        pdf = pd.DataFrame(X, columns=cols).assign(id=np.arange(len(X), dtype=np.int64))
        schema = ", ".join(f"{c} double" for c in cols) + ", id long"
        return spark.createDataFrame(pdf, schema).repartition(partitions, "id").sortWithinPartitions("id"), cols

    return make


@pytest.fixture
def make_blocks(make_df):
    def make(X, partitions=4):
        return to_blocks(*make_df(X, partitions))

    return make
