from datetime import datetime
# import io
import logging
import pandas as pd
from io import BytesIO
from sklearn.datasets import load_wine
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, trim
import socket
import os
# import json
# import joblib
# from minio import Minio
import pickle

from sklearn.model_selection import train_test_split
from sklearn.preprocessing import StandardScaler
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import accuracy_score

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.models import Variable
from airflow.utils.dates import days_ago
from pyspark.sql.functions import current_timestamp

    
    
    

def run_update_dds2dm():
        
    CLICKHOUSE_HOST = "clickhouse"
    CLICKHOUSE_HTTP_PORT = "8123"
    CLICKHOUSE_DB = "customer_churn"
    CLICKHOUSE_TABLE = "fct_customer_churn"
    CLICKHOUSE_USER = "clickhouseaadmin"
    CLICKHOUSE_PASSWORD = "clickhouseaadmin123"

    
    log = logging.getLogger(__name__)
    # """Тест подключения к Spark кластеру"""
    
    print("socket hostname:", socket.gethostname())
    print("env HOSTNAME:", os.environ.get("HOSTNAME"))
    print("fqdn:", socket.getfqdn())
    print("ip:", socket.gethostbyname(socket.gethostname()))
    print()
    
    for host in ["spark-master", "spark-worker-1", "airflow-webserver", "airflow-scheduler"]:
        try:
            print(host, "->", socket.gethostbyname(host))
        except Exception as e:
            print(host, "-> ERROR:", e)
    
    input_path = "s3a://prod-dwh/STG/customer_churn_dataset-testing-master.csv"
    # output_path = "s3a://prod-dwh/ODS/customer_churn_dataset-testing-master.csv"
    
    log.info("Открываем спарк сессию")

    # path = "s3a://prod-dwh/STG/customer_churn_dataset-testing-master.csv"
    # print("Reading:", path)
    
    # spark = (
    #     SparkSession.builder
    #     .appName("save file to ClickHouse")
    #     .master("spark://spark-master:7077")
    #     .config("spark.driver.host", "airflow-scheduler")
    #     .config("spark.driver.bindAddress", "0.0.0.0")
    #     .config("spark.driver.port", "37771")
    #     .config("spark.blockManager.port", "37772")
    #     .config("spark.jars.packages", 
    #             "org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262")
    #     .config("spark.hadoop.fs.s3a.aws.credentials.provider", "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider")
    #     .config("spark.hadoop.fs.s3a.endpoint", "http://minio-1:9000")
    #     .config("spark.hadoop.fs.s3a.access.key", "minioadmin")
    #     .config("spark.hadoop.fs.s3a.secret.key", "minioadmin123")
    #     .config("spark.hadoop.fs.s3a.endpoint.region", "ru-central1")
    #     .config("spark.hadoop.fs.s3a.path.style.access", "true")
    #     .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    #     .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
    #     .config("mapreduce.fileoutputcommitter.marksuccessfuljobs", "false")
    #     .getOrCreate()
    # )
    
    
    
    spark = (
        SparkSession.builder
        .appName("save file to ClickHouse")
        .master("spark://spark-master:7077")
        .config("spark.driver.host", "airflow-scheduler")
        .config("spark.driver.bindAddress", "0.0.0.0")
        .config("spark.driver.port", "37771")
        .config("spark.blockManager.port", "37772")
        .config(
            "spark.jars.packages",
            "org.apache.hadoop:hadoop-aws:3.3.4,"
            "com.amazonaws:aws-java-sdk-bundle:1.12.262,"
            "com.clickhouse:clickhouse-jdbc:0.6.3"
        )
        .config("spark.hadoop.fs.s3a.aws.credentials.provider", "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider")
        .config("spark.hadoop.fs.s3a.endpoint", "http://minio-1:9000")
        .config("spark.hadoop.fs.s3a.access.key", "minioadmin")
        .config("spark.hadoop.fs.s3a.secret.key", "minioadmin123")
        .config("spark.hadoop.fs.s3a.endpoint.region", "ru-central1")
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("mapreduce.fileoutputcommitter.marksuccessfuljobs", "false")
        .getOrCreate()
    )
    
    print("Spark version:", spark.version)
    print("Hadoop version:", spark.sparkContext._jvm.org.apache.hadoop.util.VersionInfo.getVersion())
    
    log.info("Читаем объект с ODS")

    
    try:
        log.info("Читаем CSV из MinIO/ODS")
        
        df = (
            spark.read
            .option("header", "true")
            .option("inferSchema", "true")
            .option("sep", ",")
            .csv(input_path)
        )
        # log.info("Базовая очистка строковых колонок")
        
        # for field in df.schema.fields:
        #     if field.dataType.simpleString() == "string":
        #         df = df.withColumn(field.name, trim(col(field.name)))
        
        log.info("Показываем схему")
        df.printSchema()
        log.info("-----------------------------------------")
        
        log.info("Переименовываем колонки под схему ClickHouse")

        rename_mapping = {
            "CustomerID": "customer_id",
            "Age": "age",
            "Gender": "gender",
            "Tenure": "tenure",
            "Usage Frequency": "usage_frequency",
            "Support Calls": "support_calls",
            "Payment Delay": "payment_delay",
            "Subscription Type": "subscription_type",
            "Contract Length": "contract_length",
            "Total Spend": "total_spend",
            "Last Interaction": "last_interaction",
            "Churn": "churn"
        }

        for old_name, new_name in rename_mapping.items():
            if old_name in df.columns:
                df = df.withColumnRenamed(old_name, new_name)
        
        log.info("Переименовали")
        
        log.info("Добавляем поле с датой в df")
        df = df.withColumn("load_dttm", current_timestamp())
        log.info("-----------------------------------------")
        
        log.info("Показываем схему")
        df.printSchema()

        log.info("Количество строк: %s", df.count())

        # jdbc_url = f"jdbc:clickhouse://{CLICKHOUSE_HOST}:{CLICKHOUSE_HTTP_PORT}/{CLICKHOUSE_DB}"
        jdbc_url = (
            f"jdbc:clickhouse:http://{CLICKHOUSE_HOST}:{CLICKHOUSE_HTTP_PORT}/{CLICKHOUSE_DB}"
            f"?compress=0&decompress=0"
        )           

        connection_properties = {
            "driver": "com.clickhouse.jdbc.ClickHouseDriver",
            "user": CLICKHOUSE_USER,
            "password": CLICKHOUSE_PASSWORD,
            "socket_timeout": "300000",
            "batchsize": "10000"
        }

        log.info("Пишем данные в ClickHouse таблицу %s.%s", CLICKHOUSE_DB, CLICKHOUSE_TABLE)
        (
            df.write
            .mode("append")
            .jdbc(
                url=jdbc_url,
                table=CLICKHOUSE_TABLE,
                properties=connection_properties
            )
        )

        log.info("Загрузка завершена успешно")

    finally:
        spark.stop()
        log.info("Spark session остановлена")
    
    
    return 'Таска отработала правильно!'



# with DAG(
#     dag_id='run_update_dds2dm_move_dag',
#     start_date=days_ago(1),
#     schedule=None,
#     catchup=False,
#     tags=['dds', 'dm'],
# ) as dag:

#     task_run_update_dds2dm = PythonOperator(
#         task_id='run_update_dds2dm',
#         python_callable=run_update_dds2dm,
#     )


