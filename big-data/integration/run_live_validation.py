from __future__ import annotations

import argparse
import json
import os
import re
import shlex
import subprocess
import sys
import time
import uuid
from collections import defaultdict
from dataclasses import dataclass
from pathlib import Path
from typing import Any

TOPIC_PREFIX = "fraudguard-it"
EVENT_TIME_ANCHOR = "2025-01-01T00:00:00Z"
EXPECTED_SPARK_VERSION = "3.5.5"
EXPECTED_SCALA_BINARY = "2.12"
EXPECTED_PYTHON_MINOR = (3, 11)
VALID_HEADER = (
    "step,type,amount,nameOrig,oldbalanceOrg,newbalanceOrig,nameDest,oldbalanceDest,"
    "newbalanceDest,isFraud,isFlaggedFraud\n"
)
SYNTHETIC_ROWS = (
    "1,TRANSFER,10.25,C100,100.00,89.75,C200,0.00,10.25,0,0\n"
    "1,TRANSFER,10.25,C100,100.00,89.75,C200,0.00,10.25,0,0\n"
    "2,PAYMENT,4.50,C200,20.00,15.50,C300,0.00,4.50,0,0\n"
    "3,CASH_OUT,5.00,C100,89.75,84.75,C400,0.00,5.00,0,0\n"
)


class IntegrationError(RuntimeError):
    pass


@dataclass(frozen=True)
class RuntimeConfig:
    repo_root: Path
    run_id: str
    run_root: Path
    container_big_data: str
    topic: str
    host_brokers: str
    spark_brokers: str
    spark_master_url: str
    spark_service: str
    worker_service: str

    @property
    def container_run_root(self) -> str:
        return f"{self.container_big_data}/integration/.runs/{self.run_id}"


class Compose:
    def __init__(self, config: RuntimeConfig) -> None:
        self.config = config
        self.base = [
            "docker", "compose", "--project-directory", str(config.repo_root),
            "-f", str(config.repo_root / "docker-compose.yml"),
        ]

    def run(self, args: list[str], *, service: str | None = None,
            env: dict[str, str] | None = None, workdir: str | None = None, timeout: float = 60,
            check: bool = True) -> subprocess.CompletedProcess[str]:
        command = self.base + args
        if service is not None:
            command = self.base + ["exec", "-T"]
            if workdir is not None:
                command.extend(["--workdir", workdir])
            for name, value in (env or {}).items():
                command.extend(["-e", f"{name}={value}"])
            command.append(service)
            command.extend(args)
        result = subprocess.run(
            command, cwd=self.config.repo_root, text=True, encoding="utf-8",
            errors="replace", stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
            timeout=timeout, check=False,
        )
        if check and result.returncode:
            raise IntegrationError(
                f"command failed ({result.returncode}): {shlex.join(command)}\n"
                f"{result.stdout[-5000:]}"
            )
        return result

    def exec_detached(self, service: str, env: dict[str, str],
                      command: list[str]) -> subprocess.CompletedProcess[str]:
        args = self.base + ["exec", "-T", "-d", "--workdir", self.config.container_big_data]
        for name, value in env.items():
            args.extend(["-e", f"{name}={value}"])
        args.append(service)
        args.extend(command)
        result = subprocess.run(
            args, cwd=self.config.repo_root, text=True, encoding="utf-8",
            errors="replace", stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
            timeout=30, check=False,
        )
        if result.returncode:
            raise IntegrationError(
                f"could not start Spark query in existing service {service}:\n"
                f"{result.stdout[-3000:]}"
            )
        return result


def safe_run_id() -> str:
    return uuid.uuid4().hex[:12]


def safe_topic_name(run_id: str) -> str:
    if not re.fullmatch(r"[a-f0-9]{12}", run_id):
        raise ValueError("run id must be 12 lowercase hexadecimal characters")
    return f"{TOPIC_PREFIX}-{run_id}"


def parse_json_summary(stderr: str) -> dict[str, Any]:
    for line in reversed(stderr.splitlines()):
        try:
            value = json.loads(line)
        except json.JSONDecodeError:
            continue
        if isinstance(value, dict) and "attempted" in value:
            return value
    raise IntegrationError("producer CLI did not print its delivery summary")


def validate_delivery_summary(summary: dict[str, Any], expected: int) -> None:
    if summary.get("attempted") != expected:
        raise IntegrationError(f"producer attempted {summary.get('attempted')}, expected {expected}")
    if summary.get("delivered") != expected:
        raise IntegrationError(f"producer acknowledgments {summary.get('delivered')}, expected {expected}")
    if summary.get("delivery_failed") != 0 or summary.get("pending") != 0:
        raise IntegrationError("producer reported failed or unacknowledged records")
    if summary.get("errors"):
        raise IntegrationError("producer summary contains errors")


def records_by_partition(messages: list[dict[str, Any]]) -> dict[int, list[dict[str, Any]]]:
    grouped: dict[int, list[dict[str, Any]]] = defaultdict(list)
    for record in messages:
        grouped[int(record["partition"])].append(record)
    for rows in grouped.values():
        rows.sort(key=lambda row: int(row["offset"]))
    return dict(grouped)


def validate_replay_batches(first: list[dict[str, Any]],
                            second: list[dict[str, Any]]) -> None:
    first_by_partition = records_by_partition(first)
    second_by_partition = records_by_partition(second)
    first_ids = {part: [row["event"]["id_transaction"] for row in rows]
                 for part, rows in first_by_partition.items()}
    second_ids = {part: [row["event"]["id_transaction"] for row in rows]
                  for part, rows in second_by_partition.items()}
    if first_ids != second_ids:
        raise IntegrationError("replaying the exact source did not reproduce per-partition IDs")
    sender_partitions: dict[str, set[int]] = defaultdict(set)
    for partition, rows in first_by_partition.items():
        coordinates = []
        for row in rows:
            event = row["event"]
            sender = event.get("nameOrig")
            if row["key"] != sender:
                raise IntegrationError("Kafka message key does not equal event nameOrig")
            sender_partitions[str(sender)].add(partition)
            coordinates.append((int(event["step"]), int(event["source_row_number"])))
            forbidden = {"isFraud", "isFlaggedFraud", "oldbalanceOrg", "oldbalanceDest", "newbalanceOrig", "newbalanceDest"}
            if forbidden.intersection(event):
                raise IntegrationError("producer event contains a forbidden inference field")
        if coordinates != sorted(coordinates):
            raise IntegrationError(f"partition {partition} is not in chronological source order")
    if any(len(parts) != 1 for parts in sender_partitions.values()):
        raise IntegrationError("a sender key appeared in more than one Kafka partition")
    if len({row["event"]["id_transaction"] for row in first}) != len(first):
        raise IntegrationError("identical source rows did not receive distinct transaction IDs")


def unique_offsets(rows: list[dict[str, Any]], field: str) -> set[tuple[int, int]]:
    offsets: list[tuple[int, int]] = []
    for row in rows:
        partition = row.get("kafka_partition", row.get("source_partition"))
        offset = row.get(field)
        if type(partition) is not int or type(offset) is not int or offset < 0:
            raise IntegrationError(f"output row has invalid Kafka metadata for {field}")
        offsets.append((partition, offset))
    if len(offsets) != len(set(offsets)):
        raise IntegrationError(f"duplicate source offsets found for {field}")
    return set(offsets)


def _repo_root() -> Path:
    return Path(__file__).resolve().parents[2]


def _required_env(name: str) -> str:
    value = os.environ.get(name, "").strip()
    if not value:
        raise IntegrationError(f"required environment variable is unset: {name}")
    return value


def _compose_config(root: Path, run_id: str) -> RuntimeConfig:
    host_brokers = _required_env("FRAUDGUARD_TEST_KAFKA_BOOTSTRAP_SERVERS")
    spark_brokers = _required_env("FRAUDGUARD_TEST_SPARK_BOOTSTRAP_SERVERS")
    container_big_data = os.environ.get(
        "FRAUDGUARD_TEST_CONTAINER_BIG_DATA", "/opt/project/big-data"
    ).rstrip("/")
    if not container_big_data.startswith("/") or ".." in Path(container_big_data).parts:
        raise IntegrationError("container big-data mount must be an absolute safe path")
    run_root = root / "big-data" / "integration" / ".runs" / run_id
    return RuntimeConfig(
        repo_root=root, run_id=run_id, run_root=run_root,
        container_big_data=container_big_data, topic=safe_topic_name(run_id),
        host_brokers=host_brokers, spark_brokers=spark_brokers,
        spark_master_url=os.environ.get(
            "FRAUDGUARD_TEST_SPARK_MASTER_URL", "spark://spark-master:7077"
        ),
        spark_service=os.environ.get("FRAUDGUARD_TEST_SPARK_SERVICE", "spark-master"),
        worker_service=os.environ.get("FRAUDGUARD_TEST_SPARK_WORKER_SERVICE", "spark-worker"),
    )


def _run_container_command(compose: Compose, service: str, command: list[str], *,
                           env: dict[str, str] | None = None,
                           timeout: float = 90, check: bool = True) -> str:
    result = compose.run(
        command, service=service, env=env,
        workdir=compose.config.container_big_data,
        timeout=timeout, check=check,
    )
    return result.stdout


def verify_container_source_mounts(compose: Compose, config: RuntimeConfig) -> dict[str, str]:
    """Refuse live checks when the running Spark containers mount another checkout."""
    expected = os.path.normcase(os.path.abspath(os.path.normpath(
        str(config.repo_root / "big-data")
    )))
    verified: dict[str, str] = {}
    for service in (config.spark_service, config.worker_service):
        ps = compose.run(["ps", "-q", service], timeout=15)
        container_ids = [line.strip() for line in ps.stdout.splitlines() if line.strip()]
        if len(container_ids) != 1:
            raise IntegrationError(
                f"expected one running container for {service}; got {len(container_ids)}"
            )
        command = ["docker", "inspect", "--format", "{{json .Mounts}}", container_ids[0]]
        inspected = subprocess.run(
            command, cwd=config.repo_root, text=True, encoding="utf-8",
            errors="replace", stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
            timeout=15, check=False,
        )
        if inspected.returncode:
            raise IntegrationError(
                f"could not inspect {service} mounts: {inspected.stdout[-2000:]}"
            )
        try:
            mounts = json.loads(inspected.stdout)
        except json.JSONDecodeError as exc:
            raise IntegrationError(f"Docker returned invalid mount metadata for {service}") from exc
        source = next((mount.get("Source") for mount in mounts
                       if mount.get("Destination") == "/opt/project/big-data"), None)
        if not source:
            raise IntegrationError(f"{service} has no /opt/project/big-data bind mount")
        actual = os.path.normcase(os.path.abspath(os.path.normpath(source)))
        if actual != expected:
            raise IntegrationError(
                f"{service} mounts {source} at /opt/project/big-data, but this runner checkout is "
                f"{config.repo_root / 'big-data'}; refusing to test an older checkout"
            )
        verified[service] = source
    return verified

def validate_container_python_version(version: str, service: str) -> None:
    try:
        minor = tuple(int(part) for part in version.split(".")[:2])
    except (AttributeError, ValueError) as exc:
        raise IntegrationError(f"could not parse Python version for {service}: {version!r}") from exc
    if minor != EXPECTED_PYTHON_MINOR:
        raise IntegrationError(
            f"{service} reports Python {version}; project runtime target is 3.11.x"
        )

def _runtime_versions(compose: Compose, config: RuntimeConfig) -> dict[str, Any]:
    versions: dict[str, Any] = {}
    for label, service in (("spark_master", config.spark_service),
                           ("spark_worker", config.worker_service)):
        spark_output = _run_container_command(
            compose, service, ["spark-submit", "--version"], timeout=30
        )
        python_output = _run_container_command(
            compose, service,
            ["python3.11", "-c", "import sys; print(f'{sys.version_info.major}.{sys.version_info.minor}.{sys.version_info.micro}')"],
            timeout=15,
        )
        java_output = _run_container_command(
            compose, service, ["java", "-version"], timeout=15
        )
        spark_match = re.search(r"version\s+(\d+\.\d+\.\d+)", spark_output, re.IGNORECASE)
        scala_match = re.search(r"Scala version\s+([0-9.]+)", spark_output)
        python_match = re.search(r"\b(\d+\.\d+\.\d+)\b", python_output)
        java_match = re.search(r"(?:openjdk|java)(?: version)?\s+\"?(?:1\.)?(\d+)", java_output, re.IGNORECASE)
        if not all((spark_match, scala_match, python_match, java_match)):
            raise IntegrationError(f"could not parse runtime versions for {service}")
        versions[label] = {
            "service": service,
            "spark": spark_match.group(1),
            "scala": scala_match.group(1),
            "python": python_match.group(1),
            "java_major": int(java_match.group(1)),
        }
        validate_container_python_version(versions[label]["python"], service)
        if versions[label]["spark"] != EXPECTED_SPARK_VERSION:
            raise IntegrationError(f"{service} reports Spark {versions[label]['spark']}, expected {EXPECTED_SPARK_VERSION}")
        if not versions[label]["scala"].startswith(EXPECTED_SCALA_BINARY + "."):
            raise IntegrationError(f"{service} uses Scala {versions[label]['scala']}, expected binary {EXPECTED_SCALA_BINARY}")
        if versions[label]["java_major"] not in {8, 11, 17}:
            raise IntegrationError(f"{service} uses unsupported Java major {versions[label]['java_major']}")
    return versions


def _runtime_probe(compose: Compose, config: RuntimeConfig) -> dict[str, Any]:
    probe = config.run_root / "runtime_probe.py"
    probe.write_text(
        "import json, platform, sys\n"
        "from pyspark.sql import SparkSession\n"
        "spark = SparkSession.builder.appName('fraudguard-runtime-probe').getOrCreate()\n"
        "workers = (spark.sparkContext.parallelize(range(4), 4)\n"
        "    .map(lambda _: (platform.python_version(), sys.executable)).distinct().collect())\n"
        "result = {'spark': spark.version,\n"
        " 'scala': spark._jvm.scala.util.Properties.versionNumberString(),\n"
        " 'java': spark._jvm.java.lang.System.getProperty('java.version'),\n"
        " 'driver_python': platform.python_version(),\n"
        " 'worker_python': sorted([{'version': item[0], 'executable': item[1]} for item in workers],\n"
        "                        key=lambda item: (item['version'], item['executable']))}\n"
        "print('FRAUDGUARD_RUNTIME_JSON=' + json.dumps(result, sort_keys=True))\n"
        "spark.stop()\n",
        encoding="utf-8",
    )
    container_probe = f"{config.container_run_root}/runtime_probe.py"
    output = _run_container_command(
        compose, config.spark_service,
        ["spark-submit", "--master", config.spark_master_url, container_probe],
        env={
            "PYSPARK_PYTHON": "/opt/python311/bin/python3.11",
            "PYSPARK_DRIVER_PYTHON": "/opt/python311/bin/python3.11",
            "SPARK_LOCAL_DIRS": f"{config.container_run_root}/spark-local",
            "TMPDIR": f"{config.container_run_root}/tmp",
        },
        timeout=120,
    )
    marker = "FRAUDGUARD_RUNTIME_JSON="
    line = next((line for line in output.splitlines() if marker in line), None)
    if line is None:
        raise IntegrationError("Spark runtime probe produced no version report")
    result = json.loads(line.split(marker, 1)[1])
    if result["spark"] != EXPECTED_SPARK_VERSION:
        raise IntegrationError(f"Spark runtime probe reports {result['spark']}")
    if not result["scala"].startswith(EXPECTED_SCALA_BINARY + "."):
        raise IntegrationError(f"Spark runtime probe reports Scala {result['scala']}")
    if not result["worker_python"]:
        raise IntegrationError("Spark runtime probe did not execute a Python worker")
    driver_minor = ".".join(result["driver_python"].split(".")[:2])
    if driver_minor != "3.11":
        raise IntegrationError(f"Spark driver Python is {driver_minor}; expected 3.11.x")
    if any(".".join(item["version"].split(".")[:2]) != driver_minor
           for item in result["worker_python"]):
        raise IntegrationError("Spark driver and Python worker minor versions differ")
    return result


def _pytest_summary(output: str) -> tuple[str, dict[str, int]]:
    candidates = []
    for line in output.splitlines():
        counts = re.findall(r"\b(\d+)\s+(passed|failed|errors?|skipped)\b", line)
        if counts:
            candidates.append((line.strip(), counts))
    if not candidates:
        raise IntegrationError("pytest did not report a collected test summary")
    summary, pairs = candidates[-1]
    normalized: dict[str, int] = {}
    for count_text, outcome in pairs:
        key = "errors" if outcome in {"error", "errors"} else outcome
        normalized[key] = normalized.get(key, 0) + int(count_text)
    return summary, normalized


def _validate_pytest_result(label: str, returncode: int, output: str) -> str:
    summary, counts = _pytest_summary(output)
    problems = {name: counts.get(name, 0) for name in ("failed", "errors", "skipped")
                if counts.get(name, 0) > 0}
    if returncode or counts.get("passed", 0) <= 0 or problems:
        raise IntegrationError(
            f"{label} test suite did not pass cleanly (exit={returncode}, counts={counts}):\n"
            f"{output[-5000:]}"
        )
    return summary


def _last_pytest_summary(output: str) -> str:
    try:
        return _pytest_summary(output)[0]
    except IntegrationError:
        return "summary unavailable"


def _run_test_suites(compose: Compose, config: RuntimeConfig) -> dict[str, str]:
    host_python = Path(sys.executable)
    host_env = os.environ.copy()
    host_env["PYTHONPATH"] = str(config.repo_root / "big-data")
    host_env["PYTHONDONTWRITEBYTECODE"] = "1"
    host_env["FRAUDGUARD_PRODUCER_TEMP"] = str(config.run_root / "producer-temp")
    host_env["TEMP"] = str(config.run_root / "tmp")
    host_env["TMP"] = host_env["TEMP"]
    (config.run_root / "producer-temp").mkdir(exist_ok=True)
    (config.run_root / "tmp").mkdir(exist_ok=True)
    producer_tests = subprocess.run(
        [str(host_python), "-B", "-m", "pytest", "-p", "no:cacheprovider", "-q",
         str(config.repo_root / "big-data" / "producer" / "tests"),
         str(config.repo_root / "big-data" / "integration" / "tests")],
        cwd=config.repo_root, env=host_env, text=True, encoding="utf-8",
        errors="replace", stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
        timeout=300, check=False,
    )
    producer_summary = _validate_pytest_result(
        "producer and integration-helper", producer_tests.returncode, producer_tests.stdout
    )
    container_run = config.container_run_root
    container_tmp = f"{container_run}/tmp"
    container_spark = f"{container_run}/spark-local"
    container_ivy = f"{container_run}/ivy"
    for name in ("tmp", "spark-local", "ivy"):
        (config.run_root / name).mkdir(exist_ok=True)
    test_env = {
        "PYTHONPATH": config.container_big_data,
        "PYTHONDONTWRITEBYTECODE": "1",
        "TMPDIR": container_tmp,
        "FRAUDGUARD_SPARK_LOCAL_DIR": container_spark,
        "FRAUDGUARD_IVY_CACHE": container_ivy,
        "SPARK_LOCAL_DIRS": container_spark,
        "PYSPARK_PYTHON": "/opt/python311/bin/python3.11",
        "PYSPARK_DRIVER_PYTHON": "/opt/python311/bin/python3.11",
    }
    spark_test_result = compose.run(
        ["python3.11", "-B", "-m", "pytest", "-p", "no:cacheprovider", "-q",
         f"{config.container_big_data}/streaming/tests"],
        service=config.spark_service, env=test_env,
        workdir=config.container_big_data, timeout=900, check=False,
    )
    spark_tests = spark_test_result.stdout
    spark_summary = _validate_pytest_result(
        "Spark streaming", spark_test_result.returncode, spark_tests
    )
    return {"producer": producer_summary, "spark": spark_summary}


def _synthetic_source(path: Path) -> None:
    path.write_text(VALID_HEADER + SYNTHETIC_ROWS, encoding="utf-8", newline="")


def _create_topic(config: RuntimeConfig) -> None:
    try:
        from confluent_kafka import AdminClient
        from confluent_kafka.admin import NewTopic
    except ImportError as exc:
        raise IntegrationError(
            "the runner Python environment needs the producer extra (confluent-kafka)"
        ) from exc
    admin = AdminClient({"bootstrap.servers": config.host_brokers, "client.id": f"fg-it-admin-{config.run_id}"})
    metadata = admin.list_topics(timeout=10)
    if metadata.topics is None:
        raise IntegrationError("Kafka metadata was not returned")
    if config.topic in metadata.topics:
        raise IntegrationError("generated test topic already exists; refusing to reuse it")
    futures = admin.create_topics([
        NewTopic(config.topic, num_partitions=3, replication_factor=1,
                 config={"retention.ms": "3600000"})
    ], request_timeout=20)
    futures[config.topic].result(timeout=25)
    topic_metadata = admin.list_topics(topic=config.topic, timeout=10).topics.get(config.topic)
    if topic_metadata is None or len(topic_metadata.partitions) != 3:
        raise IntegrationError("isolated topic was not created with three partitions")


def _run_producer_replay(config: RuntimeConfig, source: Path, count: int) -> dict[str, Any]:
    env = os.environ.copy()
    env["PYTHONPATH"] = str(config.repo_root / "big-data")
    env["PYTHONDONTWRITEBYTECODE"] = "1"
    env["FRAUDGUARD_PRODUCER_TEMP"] = str(config.run_root / "producer-temp")
    command = [
        sys.executable, "-B", "-m", "producer", str(source),
        "--bootstrap-servers", config.host_brokers, "--topic", config.topic,
        "--speed", "1000000000000", "--limit", str(count),
        "--event-time-anchor", EVENT_TIME_ANCHOR, "--flush-timeout", "30",
    ]
    result = subprocess.run(
        command, cwd=config.repo_root / "big-data", env=env, text=True,
        encoding="utf-8", errors="replace", stdout=subprocess.PIPE,
        stderr=subprocess.PIPE, timeout=120, check=False,
    )
    summary = parse_json_summary(result.stderr)
    if result.returncode:
        raise IntegrationError(f"producer CLI failed ({result.returncode}): {result.stderr[-3000:]}")
    validate_delivery_summary(summary, count)
    return summary


def _consumer(config: RuntimeConfig):
    from confluent_kafka import Consumer, OFFSET_BEGINNING, TopicPartition

    consumer = Consumer({
        "bootstrap.servers": config.host_brokers,
        "group.id": f"fg-it-consumer-{config.run_id}",
        "enable.auto.commit": False,
        "auto.offset.reset": "earliest",
    })
    consumer.assign([TopicPartition(config.topic, partition, OFFSET_BEGINNING)
                     for partition in range(3)])
    return consumer


def _poll_records(consumer: Any, count: int, timeout_s: float = 30) -> list[dict[str, Any]]:
    from confluent_kafka import KafkaError

    deadline = time.monotonic() + timeout_s
    records: list[dict[str, Any]] = []
    while len(records) < count and time.monotonic() < deadline:
        message = consumer.poll(0.25)
        if message is None:
            continue
        if message.error():
            if message.error().code() == KafkaError._PARTITION_EOF:
                continue
            raise IntegrationError(f"Kafka consume failed: {message.error()}")
        try:
            event = json.loads(message.value().decode("utf-8"))
        except Exception as exc:
            raise IntegrationError("producer output was not a JSON Kafka value") from exc
        records.append({
            "partition": int(message.partition()), "offset": int(message.offset()),
            "key": message.key().decode("utf-8") if message.key() else None,
            "event": event,
        })
    if len(records) != count:
        raise IntegrationError(f"Kafka exposed {len(records)} messages, expected {count}")
    return records


def _publish_malformed(config: RuntimeConfig) -> None:
    from confluent_kafka import Producer

    failures: list[str] = []
    acknowledgments: list[tuple[int, int]] = []
    producer = Producer({
        "bootstrap.servers": config.host_brokers,
        "client.id": f"fg-it-malformed-{config.run_id}",
        "acks": "all", "enable.idempotence": True, "message.timeout.ms": 30000,
    })
    producer.produce(
        config.topic, key=b"C100", value=b"{malformed synthetic JSON",
        callback=lambda error, message: failures.append(str(error)) if error else
            acknowledgments.append((message.partition(), message.offset())),
    )
    remaining = producer.flush(30)
    if remaining or failures or len(acknowledgments) != 1:
        raise IntegrationError("malformed test record did not receive one successful Kafka acknowledgment")

def _read_json_records(path: Path) -> list[dict[str, Any]]:
    records: list[dict[str, Any]] = []
    if not path.exists():
        return records
    for output_file in sorted(path.rglob("*.json")):
        if output_file.name.startswith("."):
            continue
        for line in output_file.read_text(encoding="utf-8").splitlines():
            if line.strip():
                records.append(json.loads(line))
    return records


def _wait_for_outputs(valid: Path, quarantine: Path, valid_count: int,
                      bad_count: int, timeout_s: float = 90) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        valid_rows = _read_json_records(valid)
        bad_rows = _read_json_records(quarantine)
        if len(valid_rows) >= valid_count and len(bad_rows) >= bad_count:
            return valid_rows, bad_rows
        time.sleep(0.5)
    raise IntegrationError(
        f"Spark outputs timed out: valid={len(_read_json_records(valid))}/{valid_count}, "
        f"quarantine={len(_read_json_records(quarantine))}/{bad_count}"
    )


def _stream_env(config: RuntimeConfig) -> dict[str, str]:
    root = config.container_run_root
    local = f"{root}/spark-local"
    return {
        "PYTHONPATH": config.container_big_data,
        "PYTHONDONTWRITEBYTECODE": "1",
        "PYSPARK_PYTHON": "/opt/python311/bin/python3.11",
        "PYSPARK_DRIVER_PYTHON": "/opt/python311/bin/python3.11",
        "FRAUDGUARD_KAFKA_BOOTSTRAP_SERVERS": config.spark_brokers,
        "FRAUDGUARD_SPARK_MASTER": config.spark_master_url,
        "FRAUDGUARD_SPARK_LOCAL_DIR": local,
        "SPARK_LOCAL_DIRS": local,
        "FRAUDGUARD_IVY_CACHE": f"{root}/ivy",
        "TMPDIR": f"{root}/tmp",
    }


def _start_stream(compose: Compose, config: RuntimeConfig) -> tuple[Path, Path, Path, Path]:
    root = config.container_run_root
    checkpoint = f"{root}/checkpoints"
    valid_path = f"{root}/valid-output"
    bad_path = f"{root}/quarantine-output"
    pid_path = config.run_root / "stream.pid"
    log_path = config.run_root / "stream.log"
    remote_pid = f"{root}/stream.pid"
    remote_log = f"{root}/stream.log"
    pid_path.unlink(missing_ok=True)
    log_path.unlink(missing_ok=True)
    args = [
        "python3.11", "-B", "-m", "streaming", "--topic", config.topic,
        "--starting-offsets", "earliest", "--trigger-interval", "1 second",
        "--checkpoint-location", checkpoint,
        "--valid-output", f"json:{valid_path}",
        "--quarantine-output", f"json:{bad_path}",
        "--event-time-anchor", EVENT_TIME_ANCHOR,
    ]
    shell_command = (
        f"echo $$ > {shlex.quote(remote_pid)}; "
        f"exec {' '.join(shlex.quote(item) for item in args)} "
        f"> {shlex.quote(remote_log)} 2>&1"
    )
    compose.exec_detached(
        config.spark_service, _stream_env(config), ["/bin/sh", "-c", shell_command]
    )
    deadline = time.monotonic() + 90
    while time.monotonic() < deadline:
        if pid_path.exists():
            valid_offsets = config.run_root / "checkpoints" / "valid" / "offsets"
            bad_offsets = config.run_root / "checkpoints" / "quarantine" / "offsets"
            if valid_offsets.is_dir() and bad_offsets.is_dir():
                return pid_path, log_path, config.run_root / "valid-output", config.run_root / "quarantine-output"
            _ensure_remote_process_alive(compose, config, pid_path, log_path)
        time.sleep(0.5)
    raise IntegrationError(f"Spark route checkpoints did not start; log: {log_path}")


def _ensure_remote_process_alive(compose: Compose, config: RuntimeConfig,
                                 pid_path: Path, log_path: Path) -> None:
    try:
        pid = int(pid_path.read_text(encoding="ascii").strip())
    except (OSError, ValueError):
        return
    if pid <= 1:
        raise IntegrationError("Spark query wrote an invalid process ID")
    result = compose.run(
        ["exec", "-T", config.spark_service, "/bin/sh", "-c", f"kill -0 {pid} 2>/dev/null"],
        check=False, timeout=10,
    )
    if result.returncode:
        tail = log_path.read_text(encoding="utf-8", errors="replace")[-4000:] if log_path.exists() else ""
        raise IntegrationError(f"Spark consumer exited before both routes started:\n{tail}")


def _stop_stream(compose: Compose, config: RuntimeConfig,
                 pid_path: Path, log_path: Path) -> None:
    if not pid_path.exists():
        return
    pid = int(pid_path.read_text(encoding="ascii").strip())
    compose.run(
        ["exec", "-T", config.spark_service, "/bin/sh", "-c", f"kill -INT {pid} 2>/dev/null || true"],
        check=False, timeout=10,
    )
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        check = compose.run(
            ["exec", "-T", config.spark_service, "/bin/sh", "-c", f"kill -0 {pid} 2>/dev/null"],
            check=False, timeout=10,
        )
        if check.returncode:
            log_text = log_path.read_text(encoding="utf-8", errors="replace") if log_path.exists() else ""
            if "Shutdown requested; stopping Spark streaming queries" not in log_text:
                raise IntegrationError("Spark consumer exited without the graceful-shutdown path")
            return
        time.sleep(0.5)
    tail = log_path.read_text(encoding="utf-8", errors="replace")[-4000:] if log_path.exists() else ""
    raise IntegrationError(f"Spark consumer did not stop cleanly after SIGINT:\n{tail}")


def _validate_outputs(valid_rows: list[dict[str, Any]], bad_rows: list[dict[str, Any]],
                      expected_valid: int, expected_bad: int) -> dict[str, Any]:
    if len(valid_rows) != expected_valid or len(bad_rows) != expected_bad:
        raise IntegrationError(f"unexpected route counts valid={len(valid_rows)}, quarantine={len(bad_rows)}")
    valid_offsets = unique_offsets(valid_rows, "kafka_offset")
    bad_offsets = unique_offsets(bad_rows, "source_offset")
    if valid_offsets & bad_offsets:
        raise IntegrationError("a source offset appeared in both valid and quarantine outputs")
    if any(row.get("error_code") != "malformed_json" for row in bad_rows):
        raise IntegrationError("malformed message did not receive malformed_json quarantine reason")
    if any(row.get("sanitized_value") is not None for row in bad_rows):
        raise IntegrationError("quarantine output unexpectedly contains a raw payload")
    return {"valid_count": len(valid_rows), "quarantine_count": len(bad_rows),
            "valid_offsets": valid_offsets, "quarantine_offsets": bad_offsets}


def _format_report(report: dict[str, Any]) -> str:
    lines = [
        "FraudGuard live integration report",
        f"Run ID: {report.get('run_id', 'unknown')}",
        f"Status: {report.get('status', 'unknown')}",
        f"Topic: {report.get('topic', 'not created')}",
    ]
    for key in ("runtime", "spark_executor_probe", "test_suites", "producer_replays",
                "kafka_visibility", "spark_ingestion", "restart"):
        if key in report:
            lines.append(f"{key}: {json.dumps(report[key], sort_keys=True)}")
    if report.get("error"):
        lines.append(f"Blocker: {report['error']}")
    return "\n".join(lines)


def execute_live() -> int:
    root = _repo_root()
    run_id = safe_run_id()
    run_root = root / "big-data" / "integration" / ".runs" / run_id
    run_root.parent.mkdir(parents=True, exist_ok=True)
    run_root.mkdir()
    for name in ("tmp", "producer-temp", "spark-local", "ivy"):
        (run_root / name).mkdir()
    report: dict[str, Any] = {"run_id": run_id, "status": "running"}
    try:
        config = _compose_config(root, run_id)
        report["topic"] = config.topic
        compose = Compose(config)
        required = {"kafka", config.spark_service, config.worker_service}
        service_result = compose.run(["ps", "--status", "running", "--services"], timeout=30)
        running = set(service_result.stdout.splitlines())
        if not required.issubset(running):
            raise IntegrationError(f"required existing services are not running: {sorted(required - running)}; runner never starts services")
        report["verified_source_mounts"] = verify_container_source_mounts(compose, config)
        report["runtime"] = _runtime_versions(compose, config)
        report["spark_executor_probe"] = _runtime_probe(compose, config)
        report["test_suites"] = _run_test_suites(compose, config)
        _create_topic(config)
        report["kafka_connectivity"] = "reachable; unique 3-partition topic created with one-hour retention"
        source = run_root / "synthetic_paysim.csv"
        _synthetic_source(source)
        count = len(SYNTHETIC_ROWS.splitlines())
        consumer = _consumer(config)
        try:
            first_summary = _run_producer_replay(config, source, count)
            first_messages = _poll_records(consumer, count)
            second_summary = _run_producer_replay(config, source, count)
            second_messages = _poll_records(consumer, count)
            validate_replay_batches(first_messages, second_messages)
        finally:
            consumer.close()
        report["producer_replays"] = {
            "first_acknowledged": first_summary["delivered"],
            "second_acknowledged": second_summary["delivered"],
            "transactions_per_replay": count,
        }
        report["kafka_visibility"] = {
            "messages_read": len(first_messages) + len(second_messages),
            "partitions": 3,
            "sender_keys_and_per_partition_chronology": "passed",
            "stable_ids_across_replay": "passed",
        }
        pid_path, log_path, valid_path, bad_path = _start_stream(compose, config)
        stream_running = True
        try:
            _publish_malformed(config)
            first_valid, first_bad = _wait_for_outputs(valid_path, bad_path, 2 * count, 1)
            _validate_outputs(first_valid, first_bad, 2 * count, 1)
            _ensure_remote_process_alive(compose, config, pid_path, log_path)
            _stop_stream(compose, config, pid_path, log_path)
            stream_running = False
            first_valid_offsets = unique_offsets(first_valid, "kafka_offset")
            first_bad_offsets = unique_offsets(first_bad, "source_offset")
            # Reuse the original valid/quarantine checkpoints; starting-offsets is ignored.
            pid_path, log_path, valid_path, bad_path = _start_stream(compose, config)
            stream_running = True
            third_summary = _run_producer_replay(config, source, count)
            _publish_malformed(config)
            final_valid, final_bad = _wait_for_outputs(valid_path, bad_path, 3 * count, 2)
            final_counts = _validate_outputs(final_valid, final_bad, 3 * count, 2)
            _ensure_remote_process_alive(compose, config, pid_path, log_path)
            if not first_valid_offsets.issubset(final_counts["valid_offsets"]):
                raise IntegrationError("restart output lost committed valid source offsets")
            if not first_bad_offsets.issubset(final_counts["quarantine_offsets"]):
                raise IntegrationError("restart output lost committed quarantine source offsets")
            new_valid = final_counts["valid_offsets"] - first_valid_offsets
            new_bad = final_counts["quarantine_offsets"] - first_bad_offsets
            if len(new_valid) != count or len(new_bad) != 1:
                raise IntegrationError("restart did not emit exactly the new Kafka source offsets")
            _stop_stream(compose, config, pid_path, log_path)
            stream_running = False
            report["spark_ingestion"] = {
                "valid_rows": final_counts["valid_count"],
                "quarantine_rows": final_counts["quarantine_count"],
                "malformed_tolerance": "passed",
                "forbidden_raw_payload_in_quarantine": "absent",
                "distinct_checkpoint_paths": [
                    f"{config.container_run_root}/checkpoints/valid",
                    f"{config.container_run_root}/checkpoints/quarantine",
                ],
            }
            report["restart"] = {
                "same_checkpoint_reused": True,
                "new_valid_source_offsets": len(new_valid),
                "new_quarantine_source_offsets": len(new_bad),
                "duplicate_source_offsets": 0,
                "replay_transaction_ids_are_intentionally_repeated": True,
            }
            if third_summary["delivered"] != count:
                raise IntegrationError("post-restart producer acknowledgments were incomplete")
        finally:
            if stream_running:
                _stop_stream(compose, config, pid_path, log_path)
        report["status"] = "PASS"
        return_code = 0
    except Exception as exc:
        report["status"] = "BLOCKED_OR_FAILED"
        report["error"] = f"{type(exc).__name__}: {exc}"
        return_code = 1
    finally:
        report_path = run_root / "report.json"
        report_path.write_text(json.dumps(report, indent=2, sort_keys=True), encoding="utf-8")
        print(_format_report(report))
        print(f"Report file: {report_path}")
    return return_code


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Verify the producer and Spark consumer against already-running team services."
    )
    parser.add_argument(
        "--execute-live", action="store_true",
        help="explicitly allow one unique Kafka test topic and synthetic test messages",
    )
    args = parser.parse_args(argv)
    if not args.execute_live:
        print("No live operation performed. Review INTEGRATION_RUNBOOK.md, then pass --execute-live.")
        return 2
    return execute_live()


if __name__ == "__main__":
    raise SystemExit(main())
