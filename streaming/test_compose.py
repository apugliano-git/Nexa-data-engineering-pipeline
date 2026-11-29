"""Check the supported local Spark runtime without starting any service."""

import json
import os
from pathlib import Path
import shutil
import subprocess
from tempfile import TemporaryDirectory


def test_compose_runtime():
    config = json.loads(subprocess.check_output(
        ["docker", "compose", "--profile", "*", "config", "--format", "json"], text=True
    ))
    services = config["services"]
    assert services["spark-bronze-init"]["network_mode"] == "none"
    assert services["spark-silver"]["profiles"] == ["legacy"]
    assert services["spark-smoke-test"]["profiles"] == ["test"]
    for name, service in services.items():
        if name == "spark-bronze-init":
            continue
        command = " ".join(service["command"])
        assert "spark.ui.enabled=false" in command, name
        assert "spark.driver.bindAddress=127.0.0.1" in command, name
        assert "spark.driver.host=127.0.0.1" in command, name
        assert not service.get("ports"), name
        if name in ("spark-bronze", "spark-silver", "spark-silver-events", "spark-window-metrics"):
            assert "spark.sql.parquet.int96RebaseModeInWrite=CORRECTED" in command, name
    report_mounts = services["spark-gold-report"]["volumes"]
    assert all(mount["read_only"] for mount in report_mounts)
    metrics = next(mount for mount in report_mounts if mount["target"].endswith("/windows"))
    # Older Compose versions omit false bind options from the rendered JSON.
    assert metrics["bind"].get("create_host_path", False) is False


def test_verification_rejects_unsupported_checks_before_setup():
    runner = Path(__file__).resolve().parents[1] / "verify.sh"
    with TemporaryDirectory() as directory:
        copy = shutil.copy(runner, directory)
        docker = Path(directory) / "docker"
        docker.write_text('#!/bin/sh\n: > "${0%/*}/docker-called"\nexit 97\n')
        docker.chmod(0o755)
        env = {**os.environ, "PATH": directory + os.pathsep + os.environ.get("PATH", os.defpath)}
        streaming = Path(directory) / "streaming"
        streaming.mkdir()
        # Fail before Docker if an unsupported name ever reaches runner setup.
        (streaming / "test_compose.py").write_text("raise SystemExit('Unexpected setup')\n")
        (streaming / "test_ratchet_pipeline.py").touch()
        (Path(directory) / "test_pipeline.py").touch()
        for check in ("test_ratchet_pipeline.py", "test_compose.py", "../test_pipeline.py"):
            result = subprocess.run(
                ["sh", copy, check], capture_output=True, text=True, check=False, env=env
            )
            assert not (Path(directory) / "docker-called").exists()
            assert result.returncode == 2, (check, result.returncode)
            assert result.stderr == f"Unsupported synthetic check: {check}\n"
            assert not result.stdout, result.stdout


if __name__ == "__main__":
    test_compose_runtime()
    test_verification_rejects_unsupported_checks_before_setup()
    print("NEXA_COMPOSE_RUNTIME_TEST_OK")
