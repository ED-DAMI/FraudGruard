# FraudGuard Kafka and Spark Integration Runbook

**Purpose:** hand over live T06/T07 verification to Mohamed using the existing FraudGuard Kafka and Spark services. This runbook and runner are locally reviewed, but the Docker integration has not run in Israe's environment.

## Safety and scope

- The runner only uses `docker compose ps` and `docker compose exec`. It never calls `up`, `down`, `restart`, `rm`, `prune`, volume commands, or HDFS commands. Kafka, Spark master, and Spark worker must already be running.
- The only broker write is a new uniquely named `fraudguard-it-<run-id>` topic with three partitions, one replica, and one-hour retention. The runner refuses to reuse an existing topic and does not delete the created topic. It publishes only generated synthetic records; it never publishes to `transactions`.
- Spark checkpoints, JSON outputs, probe files, producer snapshots, test temp files, and the JSON report live in `big-data/integration/.runs/<run-id>/`, inside the Compose `big-data` bind mount. On the approved D: repository these files remain on D:. That directory is ignored by the integration package `.gitignore`.
- No HDFS data, container lifecycle, Docker volume creation/removal/reset, teammate source code, credentials, tracked `.env`, or full PaySim file is touched. The Kafka test topic does write synthetic records to the existing broker storage; it has one-hour retention and is not deleted by the runner. Compose reads the operator's existing untracked `.env` if required; the runner never creates or prints it.
- `--execute-live` is required. Without it, the program performs no live operation.

## Preconditions

1. Use the published `feat/israe-fraud-streaming` branch and the approved D: storage helper. Do not run dependency installation from the handover command.
2. The existing Compose project must already have `kafka`, `spark-master`, and `spark-worker` running. Compose must be able to read the operator's local config.
3. The host D: Python environment must already contain pytest and the producer extra (confluent-kafka). Both Spark master and worker must expose Python 3.11.x as python3, and the Spark master must already contain pytest and the repository's Spark dependencies. pyproject.toml and uv.lock require Python >=3.11. Mohamed's reported Python 3.8 image is incompatible; the runner rejects it before creating a Kafka test topic. The runner installs nothing and does not alter containers.
4. Host Kafka and in-Compose Kafka addresses are separate configurable values. The examples below use Mohamed's confirmed host port `localhost:9092` and Compose address `kafka:29092`.
5. Spark may resolve `spark-sql-kafka-0-10_2.12:3.5.5` at runtime. The runner points Ivy and Spark temporary paths at the D-backed bind mount. If Maven access is unavailable and the connector is not cached, the run stops with a report; no Docker image pull is attempted.

## Spark Python runtime alignment

The Spark 3.5.5 engine supports Python 3.8+, but this repository requires Python >=3.11. The repository guard enforces that minimum. The deployment target is specifically Python 3.11.x, and the runner checks that exact minor on both services and the Spark worker processes. Keep Spark 3.5.5 and the _2.12:3.5.5 connector. No Compose or Dockerfile change was made here.

### Proposed Compose patch (for Mohamed to review; not applied)

Keep the existing `apache/spark:${SPARK_VERSION}-python3` base in both stages. That preserves the current Spark, Java, Scala, and connector image lineage. Replace only the existing `spark-master.build` block with this. The `ENV` lines are part of the built image inherited by both services, so the worker's separate Compose resource environment remains intact:

```yaml
  spark-master:
    <<: *spark
    build:
      dockerfile_inline: |
        FROM apache/spark:${SPARK_VERSION}-python3 AS python-build
        USER root
        RUN set -eux; \
            apt-get update; \
            apt-get install -y --no-install-recommends build-essential ca-certificates wget \
              libbz2-dev libffi-dev liblzma-dev libncurses-dev libreadline-dev \
              libsqlite3-dev libssl-dev zlib1g-dev libexpat1-dev libgdbm-dev \
              libgdbm-compat-dev uuid-dev; \
            wget -O /tmp/Python-3.11.17.tgz \
              https://www.python.org/ftp/python/3.11.17/Python-3.11.17.tgz; \
            echo '53cdee63ac4bf12387b7b33a53d3b1f8f4941cad73807a7b4fe91bb001ef004a  /tmp/Python-3.11.17.tgz' | sha256sum -c -; \
            tar -xzf /tmp/Python-3.11.17.tgz -C /tmp; \
            cd /tmp/Python-3.11.17; \
            ./configure --prefix=/opt/python311 --with-ensurepip=install; \
            make -j2; \
            make altinstall; \
            rm -rf /tmp/Python-3.11.17 /tmp/Python-3.11.17.tgz
        FROM apache/spark:${SPARK_VERSION}-python3
        USER root
        RUN apt-get update && apt-get install -y --no-install-recommends \
              libbz2-1.0 libffi8 liblzma5 libncursesw6 libreadline8 libsqlite3-0 \
              libssl3 zlib1g libexpat1 libgdbm6 libgdbm-compat4 libuuid1 \
            && rm -rf /var/lib/apt/lists/*
        COPY --from=python-build /opt/python311 /opt/python311
        RUN ln -sf /opt/python311/bin/python3.11 /usr/local/bin/python3 \
            && /opt/python311/bin/python3.11 -m pip install --no-cache-dir numpy==${NUMPY_VERSION}
        ENV PATH="/opt/python311/bin:${PATH}"
        ENV PYSPARK_PYTHON=/opt/python311/bin/python3.11
        ENV PYSPARK_DRIVER_PYTHON=/opt/python311/bin/python3.11
        USER spark
```

The Python source archive and checksum are from the official Python 3.11.17 release page: <https://www.python.org/downloads/release/python-31117/>. Before a future rebuild, update the version and checksum together if Mohamed selects a newer 3.11 security release. The existing Compose image tag and NumPy pin remain in place; no Kafka, Hadoop, MongoDB, PostgreSQL, HDFS volume, or data service configuration changes are proposed.

After the image definition is approved and changed, Mohamed can rebuild and recreate only the two Spark services:

    docker compose build spark-master
    docker compose up -d --no-deps --force-recreate spark-master spark-worker
    docker compose exec -T spark-master python3 -c 'import sys; print(sys.executable, sys.version); assert sys.version_info[:2] == (3, 11)'
    docker compose exec -T spark-worker python3 -c 'import sys; print(sys.executable, sys.version); assert sys.version_info[:2] == (3, 11)'
    docker compose exec -T spark-master java -version
    docker compose exec -T spark-worker java -version
    docker compose exec -T spark-master /opt/spark/bin/spark-submit --version
    docker compose exec -T spark-worker /opt/spark/bin/spark-submit --version
    docker compose exec -T --workdir /opt/project/big-data spark-master python3 -B -m streaming --help

The Python commands assert the 3.11 minor on both services. `java -version` and `spark-submit --version` record the Java/Spark/Scala runtime from each image. The last command verifies import and CLI startup without opening Kafka or creating checkpoints. Then run the synthetic integration procedure below. These rebuild/recreate commands have not been run by Israe because they change Mohamed's infrastructure.
## Git Bash command

Start in the repository root in Git Bash. The PowerShell helper loads the D: venv/cache/temp configuration before Python runs.

```bash
cd /d/Development/FraudGruard
export FRAUDGUARD_TEST_KAFKA_BOOTSTRAP_SERVERS="localhost:9092"
export FRAUDGUARD_TEST_SPARK_BOOTSTRAP_SERVERS="kafka:29092"
REPO_WIN="$(cygpath -w "$PWD")"
powershell.exe -NoProfile -Command ". 'D:\Development\FraudGruard-runtime\use-storage.ps1'; Set-Location '$REPO_WIN'; \$env:PYTHONPATH = (Join-Path (Get-Location) 'big-data'); & (Join-Path \$env:UV_PROJECT_ENVIRONMENT 'Scripts\python.exe') -B .\big-data\integration\run_live_validation.py --execute-live"
```

To use a different approved broker address, set `FRAUDGUARD_TEST_KAFKA_BOOTSTRAP_SERVERS` and `FRAUDGUARD_TEST_SPARK_BOOTSTRAP_SERVERS` before the command. Optional overrides are `FRAUDGUARD_TEST_SPARK_MASTER_URL`, `FRAUDGUARD_TEST_SPARK_SERVICE`, `FRAUDGUARD_TEST_SPARK_WORKER_SERVICE`, and `FRAUDGUARD_TEST_CONTAINER_BIG_DATA`.

## What the runner verifies

1. Confirms the existing Kafka, Spark master, and Spark worker services are already running.
2. Reads Spark, Scala, Python, and Java versions from both Spark services. A Spark job also checks actual Python worker versions and driver/worker minor-version agreement.
3. Runs all producer tests in the D: environment and all streaming tests, including T07 route/checkpoint and T08 Spark tests, inside the Spark master container. Any failed, skipped, or errored Spark test stops the live phase.
4. Creates the unique test topic and checks broker metadata.
5. Runs the real T06 producer CLI twice on the same four-row synthetic PaySim CSV. It requires full delivery acknowledgments, consumes both runs, checks JSON visibility and `nameOrig` keys, verifies per-partition chronological ordering, stable IDs across replays, and distinct IDs for identical source rows.
6. Starts the real T07 consumer CLI against that topic with independent valid and quarantine checkpoints and JSON outputs. It verifies valid messages and a malformed synthetic message are routed separately.
7. Sends SIGINT to the consumer process, starts it again with the same checkpoints and output directories, then publishes a third identical replay and another malformed message. It checks that new records arrive, earlier output source offsets do not repeat, and each route's checkpoint identity remains the same.

Transaction IDs repeat by design across the identical replays. The test detects duplicate Kafka source offsets; it does not claim permanent or end-to-end exactly-once deduplication. Valid and quarantine are separate Spark queries and retain separate checkpoints.

## Report and cleanup

The runner prints a concise report and writes JSON to `big-data/integration/.runs/<run-id>/report.json`. Share that report with Israe. It records the topic name because topic cleanup is not automatic. The topic has a one-hour retention setting; the runner does not delete it or change broker/volume configuration. After saving the report, the operator may remove only that run's `.runs/<run-id>` directory from the D: bind-mounted repository. Do not remove another run's directory.

If preconditions fail, the runner exits nonzero before creating a Kafka topic. If a later check fails, retain the report and the unique topic name for diagnosis. Do not infer Docker success from the runner's local helper tests; only the returned report from Mohamed's Linux Docker environment is integration evidence.

## Locally verified versus pending

The runner's Python entry point, safety gate, synthetic CSV header, summary parsing, ID/key/order checks, duplicate-offset checks, and Compose command construction have offline unit tests. The host Docker engine was unavailable during this handover, so service-version inspection, tests inside the Spark 3.5.5 image, topic creation, acknowledgments, Kafka-to-Spark processing, malformed-message isolation, and restart recovery remain pending Mohamed's execution.
