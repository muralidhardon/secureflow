# Spark 4.x image pre-loaded with the Iceberg + AWS (S3) runtime jars so
# spark-master / spark-worker / spark-submit (from Airflow) can all talk to
# the Iceberg REST catalog and MinIO without downloading packages at job time.
FROM apache/spark:4.0.4-python3

ARG ICEBERG_VERSION=1.11.0
# Must match the Hadoop line Spark 4.0.4 ships with, and the AWS SDK v2
# version hadoop-aws:3.4.1 was built against (see hadoop-project 3.4.1 pom).
ARG HADOOP_AWS_VERSION=3.4.1
ARG AWS_SDK_V2_VERSION=2.24.6

USER root

# Dropping the jars straight into $SPARK_HOME/jars makes them available to
# spark-submit, spark-class daemons (master/worker), AND jobs submitted
# remotely from the Airflow container -- no --packages download at run time.
# iceberg-spark-runtime + iceberg-aws-bundle give Iceberg table read/write
# via S3FileIO; hadoop-aws + the AWS SDK v2 bundle give plain `s3a://` reads
# (used for the raw/quarantine JSON landing zone, which isn't Iceberg).
RUN cd /opt/spark/jars && \
    curl -fsSL -o iceberg-spark-runtime-4.0_2.13-${ICEBERG_VERSION}.jar \
      "https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-spark-runtime-4.0_2.13/${ICEBERG_VERSION}/iceberg-spark-runtime-4.0_2.13-${ICEBERG_VERSION}.jar" && \
    curl -fsSL -o iceberg-aws-bundle-${ICEBERG_VERSION}.jar \
      "https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-aws-bundle/${ICEBERG_VERSION}/iceberg-aws-bundle-${ICEBERG_VERSION}.jar" && \
    curl -fsSL -o hadoop-aws-${HADOOP_AWS_VERSION}.jar \
      "https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/${HADOOP_AWS_VERSION}/hadoop-aws-${HADOOP_AWS_VERSION}.jar" && \
    curl -fsSL -o aws-sdk-java-v2-bundle-${AWS_SDK_V2_VERSION}.jar \
      "https://repo1.maven.org/maven2/software/amazon/awssdk/bundle/${AWS_SDK_V2_VERSION}/bundle-${AWS_SDK_V2_VERSION}.jar"

COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt

# Spark propagates PYSPARK_PYTHON from the driver's config to executors, so
# this exact path has to resolve on both sides (see docker/airflow/Dockerfile,
# which sets PYSPARK_PYTHON=/usr/local/bin/python3.10-spark to match the
# driver's Python minor version to this image's -- python3 here is already
# 3.10, so this is just a same-path alias, not a second interpreter).
RUN ln -sf "$(command -v python3)" /usr/local/bin/python3.10-spark

USER spark
