from functools import reduce
from operator import and_
from pathlib import Path

import yaml
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

ROOT = Path(__file__).resolve().parents[1]
FEATURES = [
    "global_active_power",
    "global_reactive_power",
    "voltage",
    "global_intensity",
    "sub_metering_1",
    "sub_metering_2",
    "sub_metering_3",
    "sub_metering_rest",
]


def all_finite(cols):
    return reduce(and_, [F.col(c).isNotNull() & ~F.isnan(c) & (F.abs(c) != float("inf")) for c in cols])


def load_config(name):
    return yaml.safe_load((ROOT / "configs" / name).read_text(encoding="utf-8"))


def get_spark(app="hw05", master="local[2]", partitions=8):
    spark = (
        SparkSession.builder.master(master)
        .appName(app)
        .config("spark.driver.memory", "4g")
        .config("spark.sql.shuffle.partitions", partitions)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def load_prepared(spark, path, partitions, part="work"):
    """Same rows in the same partitions and order on every run, so seeded results repeat exactly."""
    df = spark.read.parquet(str(path)).filter(f"part = '{part}'").drop("part")
    return df.repartition(partitions, "id").sortWithinPartitions("id")
