"""Check the supported local Spark runtime without starting any service."""

import json
import os
from pathlib import Path
import shutil
import subprocess
from tempfile import TemporaryDirectory


ROOT = Path(__file__).resolve().parents[1]
SPARK_CONF_TARGET = "/opt/spark/conf/spark-defaults.conf"
JOBS = ("spark-bronze", "spark-silver", "spark-silver-events", "spark-window-metrics")


def compose_config(**overrides):
    return json.loads(subprocess.check_output(
        ["docker", "compose", "--profile", "*", "config", "--format", "json"],
        text=True, cwd=ROOT, env={**os.environ, **overrides},
    ))


def spark_defaults():
    lines = (ROOT / "streaming/spark-defaults.conf").read_text().splitlines()
    return dict(line.split(None, 1) for line in lines if line and not line.startswith("#"))


def test_compose_runtime():
    services = compose_config()["services"]
    assert services["spark-bronze-init"]["network_mode"] == "none"
    assert services["spark-silver"]["profiles"] == ["legacy"]
    assert services["spark-smoke-test"]["profiles"] == ["test"]
    for name, service in services.items():
        assert not service.get("ports"), name
    report_mounts = services["spark-gold-report"]["volumes"]
    assert all(mount["read_only"] for mount in report_mounts)
    metrics = next(mount for mount in report_mounts if mount["target"].endswith("/windows"))
    # Older Compose versions omit false bind options from the rendered JSON.
    assert metrics["bind"].get("create_host_path", False) is False


def test_spark_settings_have_one_source():
    defaults = spark_defaults()
    assert defaults["spark.master"] == "local[2]"
    assert defaults["spark.ui.enabled"] == "false"
    assert defaults["spark.driver.bindAddress"] == "127.0.0.1"
    assert defaults["spark.driver.host"] == "127.0.0.1"
    assert defaults["spark.sql.parquet.int96RebaseModeInWrite"] == "CORRECTED"
    for name, service in compose_config()["services"].items():
        if name == "spark-bronze-init":
            continue
        command = " ".join(service["command"])
        assert "--conf" not in command, name
        # The shared settings name Delta classes, so every service must load them.
        assert "io.delta:delta-spark_2.12:3.3.0" in command, name
        mount = next(m for m in service["volumes"] if m["target"] == SPARK_CONF_TARGET)
        assert mount["read_only"] and mount["source"].endswith("/streaming/spark-defaults.conf"), name
    # The checks must run with the settings that the services use.
    runner = (ROOT / "verify.sh").read_text()
    assert SPARK_CONF_TARGET in runner and "--conf" not in runner


def test_long_running_jobs_restart_by_themselves():
    services = compose_config()["services"]
    for name, service in services.items():
        # Finite commands must end. Restarting them would repeat the work forever.
        expected = "unless-stopped" if name in JOBS else None
        assert service.get("restart") == expected, name


def test_checks_measure_the_settings_that_services_use():
    defaults = spark_defaults()
    assert defaults["spark.sql.shuffle.partitions"] == "2"
    assert defaults["spark.databricks.delta.snapshotPartitions"] == "2"
    for name in ("test_pipeline.py", "test_pipeline_load.py"):
        source = (ROOT / "streaming" / name).read_text()
        assert "shuffle.partitions" not in source, name


def test_data_belongs_to_the_host_user_and_is_private():
    me = {"NEXA_UID": str(os.getuid()), "NEXA_GID": str(os.getgid())}
    user = f"{os.getuid()}:{os.getgid()}"
    config = compose_config(**me)
    for name, service in config["services"].items():
        if name != "spark-bronze-init":
            assert service["user"] == user, name
            # Spark cannot start with a UID that has no name in /etc/passwd.
            assert any(c["target"] == "/etc/passwd" for c in service["configs"]), name
    assert f"spark:x:{user}:" in config["configs"]["spark-user"]["content"]

    with TemporaryDirectory(prefix="nexa-init-") as directory:
        shutil.copy(ROOT / "docker-compose.yml", directory)
        project = Path(directory).name.lower()
        data = Path(directory) / "data"

        def initialize(ids):
            subprocess.run(
                ["docker", "compose", "-p", project, "run", "--rm", "spark-bronze-init"],
                check=True, capture_output=True, text=True, cwd=directory,
                env={**os.environ, **ids},
            )

        try:
            # Earlier releases left data owned by the image's own user.
            initialize({"NEXA_UID": "185", "NEXA_GID": "185"})
        finally:
            initialize(me)
        paths = [data, *data.rglob("*")]
        assert data / "checkpoint/window_metrics" in paths
        for path in paths:
            stat = path.stat()
            assert (stat.st_uid, stat.st_gid) == (os.getuid(), os.getgid()), path
            assert stat.st_mode & 0o777 == 0o750, (path, oct(stat.st_mode))


def test_services_have_only_the_access_they_need():
    services = compose_config()["services"]
    for name, service in services.items():
        assert service["cap_drop"] == ["ALL"], name
        assert service["security_opt"] == ["no-new-privileges:true"], name
        if name != "spark-bronze-init":
            assert not service.get("cap_add"), name
            assert int(service["mem_limit"]) == 3 * 1024**3, name
    # The initializer changes ownership and modes, nothing else.
    assert sorted(services["spark-bronze-init"]["cap_add"]) == ["CHOWN", "DAC_OVERRIDE", "FOWNER"]

    def read_only(name):
        return {m["target"].removeprefix("/opt/nexa/data/") for m in services[name]["volumes"]
                if m["target"].startswith("/opt/nexa/data/") and m.get("read_only")}

    # A consumer cannot alter the table that it reads.
    assert read_only("spark-silver-events") == {"bronze"}
    assert read_only("spark-silver") == {"bronze"}
    assert read_only("spark-window-metrics") == {"bronze", "silver_events", "quarantine_events"}


def test_container_logs_are_bounded():
    for name, service in compose_config()["services"].items():
        logging = service["logging"]
        assert logging["driver"] == "json-file", name
        assert logging["options"] == {"max-size": "10m", "max-file": "3"}, name


def test_broker_address_comes_from_the_environment():
    name = "NEXA_KAFKA_BROKER"
    default = compose_config(**{name: ""})["services"]["spark-bronze"]["environment"]
    assert default[name] == "redpanda:29092"
    changed = compose_config(**{name: "other:9092"})["services"]["spark-bronze"]["environment"]
    assert changed[name] == "other:9092"
    source = (ROOT / "streaming/bronze_ingest.py").read_text()
    assert f'os.environ.get("{name}", "redpanda:29092")' in source


def test_recovery_can_start_from_the_oldest_event():
    name = "NEXA_STARTING_OFFSETS"
    for value, expected in (("", "latest"), ("earliest", "earliest")):
        bronze = compose_config(**{name: value})["services"]["spark-bronze"]
        assert bronze["environment"][name] == expected
    # The recovery guide moves the old tables aside. They hold raw events.
    ignored = subprocess.run(
        ["git", "check-ignore", "-q", "data-before-topic-change/"], cwd=ROOT, check=False
    )
    assert ignored.returncode == 0


def test_ci_runs_every_synthetic_check_once():
    runner = (ROOT / "verify.sh").read_text()
    checks = runner.split('synthetic_checks="', 1)[1].split('"', 1)[0].replace("\\", " ").split()
    workflow = (ROOT / ".github/workflows/verify.yml").read_text().split()
    assert {check: workflow.count(check) for check in checks} == dict.fromkeys(checks, 1)


def test_recovery_guide_covers_expired_events():
    guide = (ROOT / "docs/running-nexa.md").read_text()
    section = guide.split("### Recover from a recreated topic", 1)[1].split("\n**Bronze**", 1)[0]
    # Text from Spark's error, so a reader can find this section by searching for it.
    assert "Some data may have been lost" in section
    assert "recreated topic" in (ROOT / "README.md").read_text()


def test_verification_removes_the_broker_volume():
    with TemporaryDirectory() as directory:
        root = Path(directory)
        shutil.copy(ROOT / "verify.sh", root)
        (root / "streaming").mkdir()
        (root / "streaming/test_compose.py").touch()
        (root / "streaming/test_pipeline.py").touch()
        docker = root / "docker"
        docker.write_text('#!/bin/sh\necho "$*" >> "${0%/*}/calls"\n')
        docker.chmod(0o755)
        env = {**os.environ, "PATH": directory + os.pathsep + os.environ.get("PATH", os.defpath)}
        result = subprocess.run(
            ["sh", str(root / "verify.sh"), "test_pipeline.py"],
            capture_output=True, text=True, check=False, env=env,
        )
        logs = result.stdout.split("Verification logs: ", 1)[1].splitlines()[0]
        shutil.rmtree(logs)
        # The broker image declares a volume. Without -v, Docker keeps it after each run.
        removals = [c.split() for c in (root / "calls").read_text().splitlines() if c.startswith("rm ")]
        assert removals and all("v" in call[1] for call in removals), removals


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
    test_spark_settings_have_one_source()
    test_long_running_jobs_restart_by_themselves()
    test_checks_measure_the_settings_that_services_use()
    test_data_belongs_to_the_host_user_and_is_private()
    test_services_have_only_the_access_they_need()
    test_container_logs_are_bounded()
    test_broker_address_comes_from_the_environment()
    test_recovery_can_start_from_the_oldest_event()
    test_ci_runs_every_synthetic_check_once()
    test_recovery_guide_covers_expired_events()
    test_verification_removes_the_broker_volume()
    test_verification_rejects_unsupported_checks_before_setup()
    print("NEXA_COMPOSE_RUNTIME_TEST_OK")
