from datetime import datetime
# import io
import logging
import pandas as pd
from io import BytesIO
from sklearn.datasets import load_wine
from pyspark.sql import SparkSession
# from pyspark.sql.types import StringType, BooleanType
# from pyspark.ml.feature import StringIndexer, OneHotEncoder
# from pyspark.ml import Pipeline
# from pyspark.sql.functions import col, trim, udf
# import socket
# import os
# import json
import joblib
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
from pyspark.sql.functions import max as spark_max, udf, col
from pyspark.sql.types import DoubleType, IntegerType
from pyspark.sql.functions import pandas_udf
# from xgboost import XGBClassifier
from io import BytesIO
import boto3
# from sklearn.pipeline import Pipeline

## ОООППППАААА!


def run_update_ods2dds_move_inference():
    log = logging.getLogger(__name__)
    
    
    java_opts = (
        "--add-opens=java.base/java.nio=ALL-UNNAMED "
        "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED "
        "--add-opens=java.base/java.lang=ALL-UNNAMED "
        "--add-opens=jdk.unsupported/sun.misc=ALL-UNNAMED"
    )
    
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
        # .config("spark.sql.execution.arrow.pyspark.enabled", "false") # ДОБАВИЛ!
        # .config("spark.driver.extraJavaOptions", java_opts)
        # .config("spark.executor.extraJavaOptions", java_opts)
        # .config("spark.driver.extraJavaOptions", "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED --add-opens=java.base/java.nio=ALL-UNNAMED")
        # .config("spark.executor.extraJavaOptions", "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED --add-opens=java.base/java.nio=ALL-UNNAMED")
        .getOrCreate()
    )
    log.info('Сессия открыта')
    input_path = "s3a://prod-dwh/ODS/initial_dataset"
    output_path = "s3a://prod-dwh/DDS/data_with_churn"
    
    log.info('Читаем данные с ODS')
    df = (
        spark.read
        .option("header", "true")
        .option("inferSchema", "true")
        .parquet(input_path)
    )
    log.info('Прочитали данные с ODS')
    latest_ts = df.select(spark_max("load_ts")).collect()[0][0]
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
    
    # model_obj = s3.get_object(Bucket='prod-mlflow', Key='MODELS/xgboost_churn_model.pkl')
    # model = pickle.loads(model_obj['Body'].read())
    
    # model_obj = s3.get_object(Bucket='prod-mlflow', Key='MODELS/xgboost_churn_model.pkl')
    # model = pickle.loads(model_obj['Body'].read())  
    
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
    
    # best_threshold = 0.36
    
    # @udf(returnType=DoubleType())
    # def predict_proba_udf(*args):
    #     """
    #     Принимает на вход значения всех фичей,
    #     возвращает вероятность класса 1.
    #     """
    #     # args — это кортеж значений одной строки
    #     row = pd.DataFrame([args], columns=feature_cols)
    #     proba = float(model.predict_proba(row)[:, 1][0])
    #     return proba
    
    
    
    
    
    # @pandas_udf(DoubleType())
    # def predict_proba_udf(*cols):
    #     batch_df = pd.concat(cols, axis=1)
    #     batch_df.columns = feature_cols
    #     proba = final_pipe.predict_proba(batch_df)[:, 1]
    #     return pd.Series(proba)
    
    # @pandas_udf(IntegerType())
    # def predict_class_udf(proba_col):
    #     return pd.Series((proba_col >= best_threshold).astype(int))
    
    
    # log.info('Выполняем инференс')
    
    
    
    # df = df.withColumn(
    #     "Churn_proba",
    #     predict_proba_udf(*[col(c) for c in feature_cols])
    # )
    
    # log.info('Добавил Churn_proba')
    
    
    # df = df.withColumn(
    #     "Churn",
    #     predict_class_udf(col("Churn_proba"))
    # )
    
    log.info('Собираем данные на драйвер')
    pdf = df.toPandas()
    
    log.info(f'Данные собраны: {pdf.shape}')
    log.info('Выполняем инференс')
    
    pdf['Churn_proba'] = final_pipe.predict_proba(pdf[feature_cols])[:, 1]
    pdf['Churn'] = (pdf['Churn_proba'] >= best_threshold).astype(int)
    
    log.info('Инференс завершён')
    
    # Показываем результат
    print(pdf.head(5))
    
    # Обратно в Spark
    df = spark.createDataFrame(pdf)
    
    log.info('Инференс завершен')
    
    
    df.show(5, truncate=False)
    df.printSchema()
    
    # @udf(returnType=IntegerType())
    # def predict_class_udf(proba):
    #     return 1 if proba >= best_threshold else 0

    
    # df.printSchema()
    
    # categorical_cols = [
    #     field.name for field in df.schema.fields
    #     if isinstance(field.dataType, (StringType, BooleanType))
    # ]

    # print("Категориальные признаки:", categorical_cols)
    
    # numeric_cols = ['SeniorCitizen', 'tenure', 'MonthlyCharges', 'TotalCharges'] 
    # exclude_cols = ['load_ts']#, 'customer_id'] # ############################### НЕ ЗАБУДЬ ПРО customer_id (его сейчас нет!)
    
    
    # exclude_cols = ['load_ts', 'SeniorCitizen', 'tenure', 'MonthlyCharges', 'TotalCharges']
    # categorical_cols = [c for c in df.columns if c not in exclude_cols]
    
    # log.info(f'Признаки для модели: {categorical_cols}')
    
    # # 3.2 Создаем StringIndexer + OneHotEncoder для каждой категориальной колонки
    # stages = []
    # encoded_cols = []
    
    # for cat_col in categorical_cols:
    #     index_col = f"{cat_col}_index"
    #     ohe_col = f"{cat_col}_ohe"
        
    #     indexer = StringIndexer(
    #         inputCol=cat_col,
    #         outputCol=index_col,
    #         handleInvalid='keep'  # новые категории → максимальный индекс
    #     )
    #     encoder = OneHotEncoder(
    #         inputCol=index_col,
    #         outputCol=ohe_col,
    #         dropLast=False  # False = сохраняем все категории (3 категории → 3 бита)
    #     )
        
    #     stages.append(indexer)
    #     stages.append(encoder)
    #     encoded_cols.append(ohe_col)
    
    # ohe_pipeline = Pipeline(stages=stages)
    # ohe_model = ohe_pipeline.fit(df)
    # df = ohe_model.transform(df)
    
    # log.info('OHE завершён')
    
    # # 3.4 Показываем результат OHE
    # df.select(*categorical_cols, *encoded_cols).show(5, truncate=False)
    
    
    # num_columns = len(df.columns)
    # print(f"Количество полей: {num_columns}")
    
    log.info("Сохраняем результат на DDS")
    
    df.write \
      .mode("append") \
      .partitionBy("load_ts") \
      .parquet(output_path)
    
    
    
    spark.stop()
    log.info("Сессия закрыта")
    
    
    return "Таска отработала правильно!"
    

    
    
    
    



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