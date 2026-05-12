from datetime import datetime
import logging
import pandas as pd
from pyspark.sql import SparkSession
import pickle
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.dates import days_ago
from pyspark.sql.functions import max as spark_max, col
import boto3



def run_update_ods2dds_move_inference():
    log = logging.getLogger(__name__)
    
    log.info('Открываем сессию')
    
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
    
    log.info('Сессия открыта')
    
    input_path = 's3a://prod-dwh/ODS/initial_dataset'
    output_path = 's3a://prod-dwh/DDS/data_with_churn'
    
    log.info('Читаем данные с ODS')
    df = (
        spark.read
        .option('header', 'true')
        .option('inferSchema', 'true')
        .parquet(input_path)
    )
    log.info('Прочитали данные с ODS')
    latest_ts = df.select(spark_max('load_ts')).collect()[0][0]
    log.info('Читаем только последнюю партицию')
    log.info(f'Последняя партиция: {latest_ts}')
    
    
    df = df.filter(f"load_ts = '{latest_ts}'")
    log.info('Прочитали только последнюю партицию')
    
    df.show(5, truncate=False)
    df.printSchema()
    
    
    s3 = boto3.client(
        's3',
        endpoint_url='http://minio-1:9000',
        aws_access_key_id='minioadmin',
        aws_secret_access_key='minioadmin123'
    ) 
    
    model_obj = s3.get_object(Bucket='prod-mlflow', Key='MODELS/xgboost_churn_model.pkl')
    model_artifact = pickle.loads(model_obj['Body'].read())
    
    final_pipe = model_artifact['model']
    feature_set = model_artifact['feature_set']
    best_threshold = model_artifact['best_threshold']
    
    log.info(f'Модель загружена: {type(final_pipe)}')
    log.info(f'Признаки: {feature_set}')
    log.info(f'Порог: {best_threshold}')
    
    log.info('Модель загружена')
    
    feature_cols = [c for c in feature_set if c in df.columns]
    log.info(f'Признаки для инференса: {feature_cols}')
    
    log.info('Собираем данные на драйвер')
    pdf = df.toPandas()
    
    log.info(f'Данные собраны: {pdf.shape}')
    log.info('Выполняем инференс')
    
    pdf['Churn_proba'] = final_pipe.predict_proba(pdf[feature_cols])[:, 1]
    pdf['Churn'] = (pdf['Churn_proba'] >= best_threshold).astype(int)
    
    log.info('Инференс завершён')
    
    
    df = spark.createDataFrame(pdf)
    
    df.show(5, truncate=False)
    df.printSchema()

    
    log.info(f'Сохраняем результат в партицию {latest_ts} на DDS')
    
    df.write \
      .mode('overwrite') \
      .parquet(output_path)
    
    log.info(f'Результат сохранен в партицию {latest_ts} на DDS')
    
    spark.stop()
    log.info('Сессия закрыта')
    
    
    return 'Таска отработала правильно!'
    


with DAG(
    dag_id='run_update_ods2dds_move_inference_dag',
    start_date=days_ago(1),
    schedule=None,
    catchup=False,
    tags=['DDS', 'inference'],
) as dag:

    hello_task = PythonOperator(
        task_id='run_update_ods2dds_move_inference',
        python_callable=run_update_ods2dds_move_inference,
    )