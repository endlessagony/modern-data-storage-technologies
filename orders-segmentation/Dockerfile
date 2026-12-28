FROM ubuntu:24.04

RUN apt-get update \
 && apt-get install -y --no-install-recommends \
      ca-certificates python3-venv openjdk-21-jre-headless \
      libpostgresql-jdbc-java postgresql-client \
 && rm -rf /var/lib/apt/lists/*

ENV PATH=/opt/venv/bin:$PATH \
    AIRFLOW_HOME=/opt/airflow \
    PYTHONUNBUFFERED=1

COPY requirements.txt /tmp/requirements.txt
RUN python3 -m venv /opt/venv \
 && pip install --no-cache-dir -r /tmp/requirements.txt \
      -c https://raw.githubusercontent.com/apache/airflow/constraints-3.1.8/constraints-3.12.txt

# В образе ubuntu:24.04 уже есть пользователь ubuntu с uid 1000.
# Spark не запускается под uid без записи в /etc/passwd.
RUN install -d -o ubuntu -g ubuntu /opt/airflow
USER ubuntu
WORKDIR /opt/airflow
CMD ["airflow", "standalone"]
