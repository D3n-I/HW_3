FROM apache/airflow:3.4.1-python3.12

USER root
RUN apt-get update \
    && apt-get install -y --no-install-recommends default-jre-headless \
    && rm -rf /var/lib/apt/lists/*
ENV JAVA_HOME=/usr/lib/jvm/default-java

USER airflow
RUN pip install --no-cache-dir --timeout 120 \
    "apache-airflow==${AIRFLOW_VERSION}" "pyspark==4.1.2"
