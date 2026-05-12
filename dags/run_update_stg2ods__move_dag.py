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
from pyspark.sql.functions import date_format



default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': days_ago(1),
    'email_on_failure': False,
    'email_on_retry': False,
}

def run_update_stg2ods():
    log = logging.getLogger(__name__)
    # """Тест подключения к Spark кластеру"""
    
    print("socket hostname:", socket.gethostname())
    print("env HOSTNAME:", os.environ.get("HOSTNAME"))
    print("fqdn:", socket.getfqdn())
    print("ip:", socket.gethostbyname(socket.gethostname()))
    print()
    print('Приступаем к созданию df-----1')
    
    for host in ["spark-master", "spark-worker-1", "airflow-webserver", "airflow-scheduler"]:
        try:
            print(host, "->", socket.gethostbyname(host))
        except Exception as e:
            print(host, "-> ERROR:", e)
    
    input_path = "s3a://prod-dwh/STG/initial_dataset.csv"
    output_path = "s3a://prod-dwh/ODS/initial_dataset"
    
    log.info("Открываем спарк сессию")
    
    spark = (
        SparkSession.builder
        .appName("read-minio-csv")
        .master("spark://spark-master:7077")
        .config("spark.driver.host", "airflow-scheduler")
        .config("spark.driver.bindAddress", "0.0.0.0")
        .config("spark.driver.port", "37771")
        .config("spark.blockManager.port", "37772")
        .config("spark.jars.packages", "org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262")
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
    
    # print("Spark version:", spark.version)
    # print("Hadoop version:", spark.sparkContext._jvm.org.apache.hadoop.util.VersionInfo.getVersion())
    
    log.info("Читаем объект со Stage и добавляем поле load_dttm")
    
    df = (
        spark.read
        .option("header", "true")
        .option("inferSchema", "true")
        .csv(input_path)
        .withColumn("load_ts", date_format(current_timestamp(), "yyyy-MM-dd_HH-mm-ss"))
    )
    

    df.show(5, truncate=False)
    df.printSchema()
    
    log.info("Сохраняем файл на ODS")
    
    df.write \
      .mode("append") \
      .partitionBy("load_ts") \
      .parquet(output_path)
      
    log.info("Данные перенесены со STG на ODS")
       
    
    spark.stop()
    log.info("Сессия закрыта")
    
    
    return "Таска отработала правильно!"



dag = DAG(
    'run_update_stg2ods__move_dag',
    default_args=default_args,
    description='run_update_stg2ods',
    schedule_interval=None,
    catchup=False,
    tags=['ODS', 'spark', 'minio'],
)


task_STG2ODS = PythonOperator(
    task_id='run_update_stg2ods',
    python_callable=run_update_stg2ods,
    dag=dag,
)


