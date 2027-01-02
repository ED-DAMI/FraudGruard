# Proposed Spark Python 3.11 runtime patch

**Status:** proposal for Mohamed's review; it has not been applied to `docker-compose.yml` or built.

## Verified compatibility inputs

- Docker Hub metadata for `apache/spark:3.5.5-python3` identifies Ubuntu 20.04 (Focal) and the `scala2.12-java11-python3-ubuntu` image lineage. Keep that image as the only base so Spark 3.5.5, Java 11, and Scala 2.12 stay unchanged: [image metadata](https://hub.docker.com/layers/apache/spark/3.5.5-python3/images/sha256-e837540b1b680e7e2b1e2801f0828c6ff59f5d62b09d30a1b0097a020bd83dd4).
- Focal's OpenSSL and FFI runtime libraries are `libssl1.1` and `libffi7`. The proposed packages `libssl3` and `libffi8` belong to newer Ubuntu releases and must not be used here.
- Python.org lists Python 3.11.18 as the current 3.11 security source release and publishes SHA-256 `5f62711b12470fd435f83f1451c1b1ef4a179aebc715c716874b0967567d814e` for `Python-3.11.18.tgz`: [official release and checksum](https://www.python.org/downloads/release/python-31118/).
- The repository requirement remains `Python >=3.11`. Python 3.11.x is the selected team deployment target so driver, executor workers, and the project environment share one minor version. Spark 3.5.5 supports Java 8/11/17; this proposal preserves the base image's Java 11.

## Exact proposed Compose replacement

Replace only the `spark-master.build.dockerfile_inline` block. The Spark master and worker already share the resulting image through the Compose anchor. Do not change any other service or volume.

```yaml
    build:
      dockerfile_inline: |
        FROM apache/spark:${SPARK_VERSION}-python3
        USER root
        RUN set -eux; \
            apt-get update; \
            apt-get install -y --no-install-recommends \
              build-essential ca-certificates pkg-config wget \
              libbz2-dev libexpat1-dev libffi-dev libgdbm-dev \
              liblzma-dev libncurses-dev libreadline-dev libsqlite3-dev libssl-dev \
              uuid-dev zlib1g-dev; \
            wget -O /tmp/Python-3.11.18.tgz \
              https://www.python.org/ftp/python/3.11.18/Python-3.11.18.tgz; \
            echo '5f62711b12470fd435f83f1451c1b1ef4a179aebc715c716874b0967567d814e  /tmp/Python-3.11.18.tgz' | sha256sum -c -; \
            tar -xzf /tmp/Python-3.11.18.tgz -C /tmp; \
            cd /tmp/Python-3.11.18; \
            ./configure --prefix=/opt/python311 --with-ensurepip=install; \
            make -j2; \
            make altinstall; \
            rm -rf /tmp/Python-3.11.18 /tmp/Python-3.11.18.tgz /var/lib/apt/lists/*
        RUN apt-get update && apt-get install -y --no-install-recommends \
              libbz2-1.0 libexpat1 libffi7 libgdbm6 \
              liblzma5 libncursesw6 libreadline8 libsqlite3-0 libssl1.1 \
              libuuid1 zlib1g \
            && rm -rf /var/lib/apt/lists/*
        ENV PATH="/opt/python311/bin:${PATH}"
        ENV PYSPARK_PYTHON=/opt/python311/bin/python3.11
        ENV PYSPARK_DRIVER_PYTHON=/opt/python311/bin/python3.11
        RUN /opt/python311/bin/python3.11 -c "import bz2, ctypes, lzma, sqlite3, ssl, zlib, pip; print(ssl.OPENSSL_VERSION)" \
            && /opt/python311/bin/python3.11 -m pip install --no-cache-dir numpy==${NUMPY_VERSION} \
            && /opt/python311/bin/python3.11 -c "import numpy; assert numpy.__version__ == '${NUMPY_VERSION}'; print(numpy.__version__)" \
            && printf '%s\n' \
                 'from pyspark.sql import SparkSession' \
                 "spark = SparkSession.builder.master('local[1]').appName('fraudguard-py311-smoke').getOrCreate()" \
                 'assert spark.range(1).count() == 1' \
                 'spark.stop()' > /tmp/fraudguard_py311_smoke.py \
            && /opt/spark/bin/spark-submit --master 'local[1]' \
                 --conf spark.ui.enabled=false /tmp/fraudguard_py311_smoke.py \
            && rm -f /tmp/fraudguard_py311_smoke.py
        USER spark
```

The source is fetched from python.org and checked before extraction. Focal package names are used for both build headers and runtime shared libraries. `make -j2` respects the team's small worker resource budget. The Spark and NumPy smoke checks are part of the proposed image build; they have **not** been executed here. A successful image build must still be followed by both-service interpreter checks and the integration runner, which also submits work to Python workers.

## Mohamed's rebuild and service checks

After Mohamed approves and applies the block in his team Compose file, from the repository root:

```bash
docker compose build spark-master
docker compose up -d --no-deps --force-recreate spark-master spark-worker
for service in spark-master spark-worker; do
  docker compose exec -T "$service" python3.11 -c 'import sys; print(sys.executable, sys.version); assert sys.version_info[:2] == (3, 11)'
  docker compose exec -T "$service" java -version
  docker compose exec -T "$service" /opt/spark/bin/spark-submit --version
  docker compose exec -T "$service" python3.11 -c 'import bz2, ctypes, lzma, sqlite3, ssl, zlib, pip, numpy; print(ssl.OPENSSL_VERSION, numpy.__version__)'
done
docker compose exec -T --workdir /opt/project/big-data spark-master python3.11 -B -m streaming --help
```

These commands rebuild and recreate only Spark services. They do not touch HDFS state, Kafka, MongoDB, PostgreSQL, or named volumes. Do not run them until the shared patch is approved.
