"""Shared helpers: config, Spark session, timing and small file writers."""
import json
import os
import platform
import sys
import time
from pathlib import Path

import yaml
from pyspark.sql import DataFrame, SparkSession

ROOT = Path(__file__).resolve().parents[1]


def load_config(path: Path = ROOT / "configs" / "config.yaml") -> dict:
    with open(path, encoding="utf-8") as f:
        return yaml.safe_load(f)


def cfg_path(cfg: dict, key: str) -> Path:
    return ROOT / cfg["paths"][key]


def get_spark(cfg: dict, app_name: str) -> SparkSession:
    conf = cfg["spark"]
    spark = (
        SparkSession.builder.appName(app_name)
        .master(conf["master"])
        .config("spark.driver.memory", conf["driver_memory"])
        .config("spark.sql.shuffle.partitions", conf["shuffle_partitions"])
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    spark.sparkContext.setCheckpointDir(str(cfg_path(cfg, "checkpoints")))
    return spark


def environment(spark: SparkSession) -> dict:
    """Parameters that the timings depend on."""
    conf = spark.sparkContext.getConf()
    return {
        "python": sys.version.split()[0],
        "spark": spark.version,
        "java": spark.sparkContext._jvm.System.getProperty("java.version"),
        "os": platform.platform(),
        "cpu_count": os.cpu_count(),
        "master": conf.get("spark.master"),
        "driver_memory": conf.get("spark.driver.memory"),
        "shuffle_partitions": conf.get("spark.sql.shuffle.partitions"),
    }


def timed(df: DataFrame) -> tuple[DataFrame, float]:
    """Cache and materialize a DataFrame; return it with the wall-clock seconds spent."""
    start = time.perf_counter()
    df = df.cache()
    df.count()
    return df, time.perf_counter() - start


def read_json(path: Path) -> dict:
    with open(path, encoding="utf-8") as f:
        return json.load(f)


def write_json(path: Path, data: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, indent=2)


def md_table(rows: list[dict], columns: list[str]) -> str:
    """Render rows as a markdown table; floats get 4 decimals, None becomes n/a."""
    def fmt(value):
        if value is None:
            return "n/a"
        return f"{value:.4f}" if isinstance(value, float) else str(value)

    lines = ["| " + " | ".join(columns) + " |", "|" + "---|" * len(columns)]
    lines += ["| " + " | ".join(fmt(r.get(c)) for c in columns) + " |" for r in rows]
    return "\n".join(lines) + "\n"
