# Copyright 2026 Canonical Ltd.
# See LICENSE file for licensing details.

"""Smoke test for the dummy job with the Charmed Spark images of a given Spark version."""

import re
from pathlib import Path

import jubilant
from tenacity import Retrying, retry_if_exception_type, stop_after_delay, wait_fixed

APP = "spark-test-app"
HUB = "spark-integration-hub-k8s"
WORKLOAD_IMAGE = "ghcr.io/canonical/charmed-spark:{version}-22.04_stable"
JOB_IMAGE = "ghcr.io/canonical/charmed-spark:{version}-22.04_stable"


def test_dummy_job(juju: jubilant.Juju, packed_charm: Path, spark_version: str) -> None:
    """Run the dummy count job through Juju and verify its Spark version and output."""
    assert juju.model is not None
    juju.deploy(HUB, channel="3/stable", trust=True)

    juju.deploy(
        packed_charm,
        APP,
        trust=True,
        resources={"spark-image": WORKLOAD_IMAGE.format(version=spark_version)},
        config={
            "spark-image": JOB_IMAGE.format(version=spark_version),
            "namespace": juju.model.rsplit(":", 1)[-1].rsplit("/", 1)[-1],
            "flavour": "dummy",
            "deploy-mode": "client",
        },
    )
    juju.integrate(f"{APP}:spark-service-account", f"{HUB}:spark-service-account")
    juju.wait(lambda status: jubilant.all_active(status, APP) and jubilant.all_agents_idle(status))

    unit = f"{APP}/0"
    juju.run(unit, "start-process", wait=120)

    for attempt in Retrying(
        retry=retry_if_exception_type(AssertionError),
        stop=stop_after_delay(300),
        wait=wait_fixed(5),
        reraise=True,
    ):
        with attempt:
            logs = juju.ssh(
                unit,
                "/charm/bin/pebble",
                "logs",
                "-n",
                "all",
                "spark-job",
                container="spark",
            )
            assert re.search(r"Total count: 100\s*$", logs, re.MULTILINE), logs
            version_pattern = rf"Running Spark version {re.escape(spark_version)}\.\d+\b"
            assert re.search(version_pattern, logs), logs
