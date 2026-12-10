# ─────────────────────────────────────────────────────────────────────────────
# Custom Airflow image: Java 17 + PySpark + project Python packages
# ─────────────────────────────────────────────────────────────────────────────
FROM apache/airflow:2.9.3-python3.11

USER root

# Install OpenJDK-17 (required by PySpark local mode)
RUN apt-get update && \
    apt-get install -y --no-install-recommends \
        openjdk-17-jdk-headless \
        procps \
        curl \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
ENV PATH="${JAVA_HOME}/bin:${PATH}"
# Prevent Spark from trying to use a Hadoop native library (not needed in local mode)
ENV SPARK_LOCAL_IP=127.0.0.1

USER airflow

# Install Python dependencies first (cached layer unless requirements.txt changes)
COPY requirements.txt /opt/airflow/requirements.txt
RUN pip install --no-cache-dir -r /opt/airflow/requirements.txt

# Copy project source into the image so it is available even without bind mounts
# (bind mounts in docker-compose.yml override these at runtime)
COPY --chown=airflow:root spark_jobs/  /opt/airflow/spark_jobs/
COPY --chown=airflow:root quality/     /opt/airflow/quality/
COPY --chown=airflow:root warehouse/   /opt/airflow/warehouse/
COPY --chown=airflow:root dashboard/   /opt/airflow/dashboard/
COPY --chown=airflow:root dags/        /opt/airflow/dags/
COPY --chown=airflow:root tests/       /opt/airflow/tests/
