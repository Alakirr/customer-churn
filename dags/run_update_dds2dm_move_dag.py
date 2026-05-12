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
from pyspark.sql.functions import max as spark_max
from pyspark.sql.functions import regexp_replace
from pyspark.sql.types import TimestampType
from pyspark.sql.functions import to_timestamp

    
     
def run_update_dds2dm():
    log = logging.getLogger(__name__)
        
    CLICKHOUSE_HOST = "clickhouse"
    CLICKHOUSE_HTTP_PORT = "8123"
    CLICKHOUSE_DB = "customer_churn"
    CLICKHOUSE_TABLE = "customer_churn_scores"
    CLICKHOUSE_USER = "clickhouseaadmin"
    CLICKHOUSE_PASSWORD = "clickhouseaadmin123"
    
    input_path = "s3a://prod-dwh/DDS/data_with_churn"
    
    log.info("Открываем сессию")
    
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
    
    log.info('Сессия открыта')
    log.info("Читаем объект с DDS")
    
    try:
        log.info("Читаем parquet из MinIO/DDS")
        
        df = (
            spark.read
            .option("header", "true")
            .option("inferSchema", "true")
            .option("sep", ",")
            .parquet(input_path)
        )
        
        latest_ts = df.select(spark_max("load_ts")).collect()[0][0]
        log.info(f'Прочитали данные из партиции {latest_ts}')

        # log.info("Базовая очистка строковых колонок")
        
        # for field in df.schema.fields:
        #     if field.dataType.simpleString() == "string":
        #         df = df.withColumn(field.name, trim(col(field.name)))
        
        log.info('Показываем схему')
        df.printSchema()
        log.info("-----------------------------------------")
        log.info("Переименовываем колонки под схему ClickHouse")

        rename_mapping = {
            'id': 'customer_id',
            'Gender': 'gender',
            'SeniorCitizen': 'seniorcitizen',
            'Partner': 'partner',
            'Dependents': 'dependents',
            'Tenure': 'tenure',
            'PhoneService': 'phoneservice',
            'MultipleLines': 'multiplelines',
            'InternetService': 'internetservice',
            'OnlineSecurity': 'onlinesecurity',
            'OnlineBackup': 'onlinebackup',
            'DeviceProtection': 'deviceprotection',
            'TechSupport': 'techsupport',
            'StreamingTV': 'streamingtv',
            'StreamingMovies': 'streamingmovies',
            'Contract': 'contract',
            'PaperlessBilling': 'paperlessbilling',
            'PaymentMethod': 'paymentmethod',
            'MonthlyCharges': 'monthlycharges',
            'TotalCharges': 'totalcharges',
            'load_ts': 'load_ts',
            'Churn': 'churn',
            'Churn_proba': 'churn_proba'
        }

        for old_name, new_name in rename_mapping.items():
            if old_name in df.columns:
                df = df.withColumnRenamed(old_name, new_name)
        
        log.info('Переименовали поля в spark.df под формат ClickHouse')
        
        log.info('Меняем тип данных у поля load_ts на формат для ClickHouse')
        
        df = df.withColumn("load_ts", regexp_replace(col("load_ts"), "_", " "))

        # Шаг 2: 2026-05-11 00-56-37 → 2026-05-11 00:56:37 (только последние 2 дефиса)
        df = df.withColumn("load_ts", regexp_replace(col("load_ts"), r"-(\d{2})$", r":\1"))
        df = df.withColumn("load_ts", regexp_replace(col("load_ts"), r"-(\d{2}):", r":\1:"))

        # Шаг 3: string → timestamp
        df = df.withColumn("load_ts", col("load_ts").cast(TimestampType()))
        
        log.info('Успешно поменяли тип поля load_ts под формат для ClickHouse')
        
        
        df.printSchema()
        df.show(5, truncate=False)

        log.info('Количество строк: %s', df.count())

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

        log.info('Пишем данные в ClickHouse таблицу %s.%s', CLICKHOUSE_DB, CLICKHOUSE_TABLE)
        (
            df.write
            .mode('append')
            .jdbc(
                url=jdbc_url,
                table=CLICKHOUSE_TABLE,
                properties=connection_properties
            )
        )

        log.info(f'Загрузка данных в ClickHouse по партиции {latest_ts} завершена успешно')

    finally:
        spark.stop()
        log.info('Сессия закрыта')
    
    return 'Таска отработала правильно!'


with DAG(
    dag_id='run_update_dds2dm_move_dag',
    start_date=days_ago(1),
    schedule=None,
    catchup=False,
    tags=['DDS', 'DM', 'CliskHouse'],
) as dag:

    task_run_update_dds2dm = PythonOperator(
        task_id='run_update_dds2dm',
        python_callable=run_update_dds2dm,
    )


