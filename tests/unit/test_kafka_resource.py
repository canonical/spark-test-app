# Copyright 2026 Canonical Ltd.
# See LICENSE file for licensing details.

import runpy
import sys
from pathlib import Path
from types import ModuleType
from unittest.mock import MagicMock, call

import pytest

KAFKA_APP = Path(__file__).resolve().parents[2] / "src" / "resource" / "kafka.py"


@pytest.fixture
def kafka_spark(monkeypatch):
    """Mock PySpark so the standalone application can run without a Spark installation."""
    pyspark = ModuleType("pyspark")
    sql = ModuleType("pyspark.sql")
    functions = ModuleType("pyspark.sql.functions")
    sql.SparkSession = MagicMock()
    functions.col = MagicMock()
    functions.udf = MagicMock()
    functions.window = MagicMock()
    monkeypatch.setitem(sys.modules, "pyspark", pyspark)
    monkeypatch.setitem(sys.modules, "pyspark.sql", sql)
    monkeypatch.setitem(sys.modules, "pyspark.sql.functions", functions)
    for key, value in {
        "KAFKA_USERNAME": "user",
        "KAFKA_PASSWORD": "password",
        "KAFKA_ENDPOINTS": "broker:9092",
        "KAFKA_TOPIC": "topic",
    }.items():
        monkeypatch.setenv(key, value)
    monkeypatch.delenv("HIVE_TABLE", raising=False)
    spark = (
        sql.SparkSession.builder.appName.return_value.enableHiveSupport.return_value.getOrCreate.return_value
    )
    reader = spark.readStream.format.return_value
    reader.option.return_value = reader
    return spark


@pytest.mark.parametrize(
    ("username", "password", "expected_username", "expected_password"),
    [
        ("user", "password", '"user"', '"password"'),
        ("user name", "pass word;=value", '"user name"', '"pass word;=value"'),
        ('user"name', 'pass"word', r'"user\"name"', r'"pass\"word"'),
        ("user\\name", 'pass\\"word\\', r'"user\\name"', r'"pass\\\"word\\"'),
    ],
)
def test_kafka_jaas_configuration(
    kafka_spark, monkeypatch, username, password, expected_username, expected_password
):
    monkeypatch.setenv("KAFKA_USERNAME", username)
    monkeypatch.setenv("KAFKA_PASSWORD", password)

    runpy.run_path(str(KAFKA_APP))

    reader = kafka_spark.readStream.format.return_value
    assert (
        call(
            "kafka.sasl.jaas.config",
            "org.apache.kafka.common.security.scram.ScramLoginModule required "
            f"username={expected_username} password={expected_password};",
        )
        in reader.option.call_args_list
    )
    assert call("kafka.sasl.mechanism", "SCRAM-SHA-512") in reader.option.call_args_list
    assert call("kafka.security.protocol", "SASL_PLAINTEXT") in reader.option.call_args_list


@pytest.mark.parametrize(
    "missing_key", ["KAFKA_USERNAME", "KAFKA_PASSWORD", "KAFKA_ENDPOINTS", "KAFKA_TOPIC"]
)
@pytest.mark.parametrize("missing_value", [None, ""])
def test_kafka_rejects_missing_input(kafka_spark, monkeypatch, missing_key, missing_value):
    if missing_value is None:
        monkeypatch.delenv(missing_key)
    else:
        monkeypatch.setenv(missing_key, missing_value)

    with pytest.raises(ValueError, match="Input malformed"):
        runpy.run_path(str(KAFKA_APP))

    kafka_spark.readStream.format.assert_not_called()
