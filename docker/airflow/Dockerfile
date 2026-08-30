# Airflow image extended with:
#  - a matching Spark client distribution, so SparkSubmitOperator can shell
#    out to `spark-submit` and talk to the standalone cluster over the network
#  - Faker/boto3, so ingestion_dag can call generator/generate.py in-process
#  - the Iceberg/AWS jars, so spark-submit's classpath resolves locally too
#
# The Spark distribution + jars are copied from the already-built
# secureflow/spark:local image (docker/spark/Dockerfile) instead of a
# separate archive.apache.org download: it's the exact distribution the
# cluster itself runs (guaranteed consistency), and skips a second ~380MB
# fetch of a large file over a mirror that isn't always fast/reliable.
# Build `docker compose build spark-master` first if this image doesn't
# exist locally yet.
FROM secureflow/spark:local AS spark_base

FROM apache/airflow:3.3.1

# Docker sets this automatically ("amd64" or "arm64") -- Debian's openjdk
# package path uses the same architecture name, so this is the portable way
# to point at the right JVM on both Intel and Apple Silicon hosts.
ARG TARGETARCH

USER root

RUN apt-get update && \
    apt-get install -y --no-install-recommends openjdk-17-jre-headless curl && \
    apt-get clean && rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-${TARGETARCH}
ENV SPARK_HOME=/opt/spark
ENV PATH="${SPARK_HOME}/bin:${PATH}"

# This image's own Python (3.13, for Airflow itself) is newer than the
# Python baked into the Spark cluster images (3.10, from apache/spark's
# Ubuntu 22.04 base) -- PySpark refuses to run the driver and executors on
# different minor versions ([PYTHON_VERSION_MISMATCH]). `uv` installs a
# matching standalone 3.10 here for the PySpark driver ONLY, via
# PYSPARK_PYTHON/PYSPARK_DRIVER_PYTHON below; Airflow itself keeps using 3.13.
# Resolve the installed interpreter by globbing uv's install directory
# directly rather than trusting `uv python find` (whose result can point
# through an unversioned alias symlink that doesn't always survive the
# layer/permission changes below) -- and self-test it at build time so a
# broken interpreter fails the build here, not a Spark job three services away.
RUN curl -LsSf https://astral.sh/uv/install.sh | env UV_INSTALL_DIR=/usr/local/bin sh && \
    uv python install 3.10 && \
    PYDIR="$(find /root/.local/share/uv/python -maxdepth 1 -type d -name 'cpython-3.10.*')" && \
    echo "Resolved Python 3.10 install dir: ${PYDIR}" && \
    test -x "${PYDIR}/bin/python3.10" && \
    ln -sf "${PYDIR}/bin/python3.10" /usr/local/bin/python3.10-spark && \
    chmod -R a+rX /root/.local/share/uv/python && \
    chmod a+rX /root /root/.local /root/.local/share /root/.local/share/uv && \
    su airflow -s /bin/bash -c "/usr/local/bin/python3.10-spark --version" && \
    uv pip install --python /usr/local/bin/python3.10-spark --break-system-packages boto3==1.43.83 && \
    chmod -R a+rX "${PYDIR}"

ENV PYSPARK_PYTHON=/usr/local/bin/python3.10-spark
ENV PYSPARK_DRIVER_PYTHON=/usr/local/bin/python3.10-spark

COPY --from=spark_base /opt/spark /opt/spark
RUN chown -R root:root /opt/spark && chmod -R a+rX /opt/spark

USER airflow

COPY docker/airflow/requirements.txt /requirements.txt
RUN pip install --no-cache-dir -r /requirements.txt
