# FROM apache/airflow:2.9.3-python3.10
FROM apache/airflow:2.9.3-python3.12


COPY requirements.txt /requirements.txt

RUN python -m pip install --upgrade pip && \
    pip install --no-cache-dir -r /requirements.txt

USER root
RUN apt update && \
    apt install -y openjdk-17-jdk

# RUN pip install pyspark
# RUN pip install clickhouse-driver
# RUN pip install clickhouse-connect

USER airflow