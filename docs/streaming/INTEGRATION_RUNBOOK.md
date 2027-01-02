# FraudGuard Kafka and Spark Integration Runbook

**Purpose:** hand over live T06/T07 verification to Mohamed using the existing FraudGuard Kafka and Spark services. This runbook and runner are locally reviewed, but the Docker integration has not run in Israe's environment.

## Safety and scope

- The runner only uses `docker compose ps`, `docker compose exec`, and read-only `docker inspect` for bind mounts. It never calls `up`, `down`, `restart`, `rm`, `prune`, volume commands, or HDFS commands. Kafka, Spark master, and Spark worker must already be running.
- The only broker write is a new uniquely named `fraudguard-it-<run-id>` topic with three partitions, one replica, and one-hour retention. The runner refuses to reuse an existing topic and does not delete the created topic. It publishes only generated synthetic records; it never publishes to `transactions`.
- Spark checkpoints, JSON outputs, probe files, producer snapshots, test temp files, and the JSON report live in `big-data/integration/.runs/<run-id>/`, inside the Compose `big-data` bind mount. On the approved D: repository these files remain on D:. That directory is ignored by the integration package `.gitignore`.
- No HDFS data, container lifecycle, Docker volume creation/removal/reset, teammate source code, credentials, tracked `.env`, or full PaySim file is touched. The Kafka test topic does write synthetic records to the existing broker storage; it has one-hour retention and is not deleted by the runner. The worktree command copies the operator's existing ignored `.env` from the development checkout only when present and confirms it remains ignored; it never prints or stages credentials. If the file is absent, stop and configure Compose locally before running.
- `--execute-live` is required. Without it, the program performs no live operation.

## Preconditions

1. Use the published `feat/israe-fraud-streaming` branch. Mohamed can use the portable Git Bash commands below; they need neither Israe's D: paths nor her virtual environment.
2. The existing Compose project must already have `kafka`, `spark-master`, and `spark-worker` running. Compose must be able to read the operator's local config.
3. The host needs uv and Python 3.11 available; uv creates a temporary runner environment for pytest and the producer extra (confluent-kafka). Both Spark services must expose Python 3.11.x as python3.11, and the Spark master must have pytest and the repository's Spark dependencies. pyproject.toml and uv.lock require Python >=3.11; 3.11.x is the deployment target. The runner rejects another minor before creating a Kafka test topic.
4. Host Kafka and in-Compose Kafka addresses are separate configurable values. The examples below use Mohamed's confirmed host port `localhost:9092` and Compose address `kafka:29092`.
5. Spark may resolve `spark-sql-kafka-0-10_2.12:3.5.5` at runtime. The runner points Ivy and Spark temporary paths under its run directory in the bind mount. If Maven access is unavailable and the connector is not cached, the run stops with a report; no Docker image pull is attempted.

## Spark Python runtime alignment

The Spark 3.5.5 engine supports Python 3.8+, but this repository requires Python >=3.11. The repository guard enforces that minimum. The deployment target is specifically Python 3.11.x, and the runner checks that exact minor on both services and the Spark worker processes. Keep Spark 3.5.5 and the _2.12:3.5.5 connector. No Compose or Dockerfile change was made here.

### Proposed Docker patch (review only)

The corrected Python 3.11.18 patch uses Ubuntu 20.04/Focal-compatible libraries (`libssl1.1`, `libffi7`) and the Python.org source checksum. It retains the Spark 3.5.5 / Java 11 / Scala 2.12 base, NumPy pin and Kafka connector lineage. The exact Compose code and smoke checks are in [PYTHON311_RUNTIME_PATCH.md](PYTHON311_RUNTIME_PATCH.md). It has not been applied or built.
## Portable Git Bash command for Mohamed

From his existing FraudGuard clone, Mohamed creates a separate detached integration worktree so his development checkout stays on its current branch. The command stops if its target path already exists.

```bash
DEV_ROOT="$(git rev-parse --show-toplevel)"
git fetch origin feat/israe-fraud-streaming
IT_ROOT="$DEV_ROOT-israe-integration"
if [ -e "$IT_ROOT" ]; then
  echo "Integration worktree path already exists: $IT_ROOT; inspect it and choose a new path."
  exit 1
fi
git worktree add --detach "$IT_ROOT" origin/feat/israe-fraud-streaming
if [ ! -f "$DEV_ROOT/.env" ] || ! git -C "$DEV_ROOT" check-ignore -q .env; then
  echo "Expected an existing ignored .env in the development checkout; stop and inspect local Compose configuration."
  exit 1
fi
cp "$DEV_ROOT/.env" "$IT_ROOT/.env"
cd "$IT_ROOT"
git check-ignore -q .env || { echo ".env is not ignored in the worktree; do not run or stage it"; exit 1; }
git status --short --branch

export FRAUDGUARD_TEST_KAFKA_BOOTSTRAP_SERVERS="localhost:9092"
export FRAUDGUARD_TEST_SPARK_BOOTSTRAP_SERVERS="kafka:29092"

# The runner refuses to proceed unless the running Spark services mount this worktree's big-data directory.
for service in spark-master spark-worker; do
  cid="$(docker compose ps -q "$service")"
  test -n "$cid" || { echo "$service is not running"; exit 1; }
  docker inspect --format '{{range .Mounts}}{{if eq .Destination "/opt/project/big-data"}}{{.Source}}{{end}}{{end}}' "$cid"
done

docker compose exec -T spark-master python3.11 -c 'import sys; print(sys.executable, sys.version); assert sys.version_info[:2] == (3, 11)'
docker compose exec -T spark-worker python3.11 -c 'import sys; print(sys.executable, sys.version); assert sys.version_info[:2] == (3, 11)'
docker compose exec -T --workdir /opt/project/big-data spark-master python3.11 -B -m streaming --help

uv run --no-project --python 3.11 \
  --with 'confluent-kafka>=2.16.2,<3' \
  --with 'pytest>=8' \
  python -B big-data/integration/run_live_validation.py --execute-live
```

The runner also checks the source mount itself. If existing services mount the normal development checkout instead of the worktree, it exits before creating a topic. Do not switch the development checkout or run against older mounted code; coordinate an isolated test Compose project and mount first.
### Israe's D: storage setup

On Israe's computer, load the storage helper before any uv command so the temporary runner environment and uv cache stay on D:. Mohamed must not use this path.

```powershell
. 'D:\Development\FraudGruard-runtime\use-storage.ps1'
Set-Location 'D:\Development\FraudGruard'
$env:PYTHONPATH = Join-Path (Get-Location) 'big-data'
$env:FRAUDGUARD_TEST_KAFKA_BOOTSTRAP_SERVERS = 'localhost:9092'
$env:FRAUDGUARD_TEST_SPARK_BOOTSTRAP_SERVERS = 'kafka:29092'
uv run --no-project --python 3.11 --with 'confluent-kafka>=2.16.2,<3' --with 'pytest>=8' python -B .\big-data\integration\run_live_validation.py --execute-live
```

## What the runner verifies

1. Confirms the existing Kafka, Spark master, and Spark worker services are already running.
2. Reads Spark, Scala, Python, and Java versions from both Spark services. A Spark job also checks actual Python worker versions and driver/worker minor-version agreement.
3. Runs producer and runner-helper tests in the host's temporary uv environment and streaming tests, including T07 route/checkpoint and T08 Spark tests, inside the Spark master container. Any failed, skipped, or errored Spark test stops the live phase.
4. Creates the unique test topic and checks broker metadata.
5. Runs the real T06 producer CLI twice on the same four-row synthetic PaySim CSV. It requires full delivery acknowledgments, consumes both runs, checks JSON visibility and `nameOrig` keys, verifies per-partition chronological ordering, stable IDs across replays, and distinct IDs for identical source rows.
6. Starts the real T07 consumer CLI against that topic with independent valid and quarantine checkpoints and JSON outputs. It verifies valid messages and a malformed synthetic message are routed separately.
7. Sends SIGINT to the consumer process, starts it again with the same checkpoints and output directories, then publishes a third identical replay and another malformed message. It checks that new records arrive, earlier output source offsets do not repeat, and each route's checkpoint identity remains the same.

Transaction IDs repeat by design across the identical replays. The test detects duplicate Kafka source offsets; it does not claim permanent or end-to-end exactly-once deduplication. Valid and quarantine are separate Spark queries and retain separate checkpoints.

## Report and cleanup

The runner prints a concise report and writes JSON to `big-data/integration/.runs/<run-id>/report.json`. Share that report with Israe. It records the topic name because topic cleanup is not automatic. The topic has a one-hour retention setting; the runner does not delete it or change broker/volume configuration. After saving the report, the operator may remove only that run's `.runs/<run-id>` directory from the repository bind mount. Do not remove another run's directory.

If preconditions fail, the runner exits nonzero before creating a Kafka topic. If a later check fails, retain the report and the unique topic name for diagnosis. Do not infer Docker success from the runner's local helper tests; only the returned report from Mohamed's Linux Docker environment is integration evidence.

## Locally verified versus pending

The runner's Python entry point, safety gate, synthetic CSV header, summary parsing, ID/key/order checks, duplicate-offset checks, and Compose command construction have offline unit tests. The host Docker engine was unavailable during this handover, so service-version inspection, tests inside the Spark 3.5.5 image, topic creation, acknowledgments, Kafka-to-Spark processing, malformed-message isolation, and restart recovery remain pending Mohamed's execution.
