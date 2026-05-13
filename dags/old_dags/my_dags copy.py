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



default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': days_ago(1),
    'email_on_failure': False,
    'email_on_retry': False,
}

def test_spark_connection():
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
    
    input_path = "s3a://prod-dwh/STG/customer_churn_dataset-testing-master.csv"
    # output_path = "s3a://prod-dwh/ODS/customer_churn_dataset-testing-master.csv" 
    output_path = "s3a://prod-dwh/ODS/"
    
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
    
    print("Spark version:", spark.version)
    print("Hadoop version:", spark.sparkContext._jvm.org.apache.hadoop.util.VersionInfo.getVersion())
    
    log.info("Читаем объект со Stage")
    
    df = (
        spark.read
        .option("header", "true")
        .option("inferSchema", "true")
        .csv(input_path)
    )
    

    df.show(5, truncate=False)
    df.printSchema()
    
    log.info("Сохраняем файл на ODS...")
    
    df.write \
      .mode("overwrite") \
      .option("header", "true") \
      .csv(output_path)
      
    log.info("File successfully moved from STG to ODS")
       
    
    spark.stop()
    print('Сессия остановлена')
    
    
    return "Таска отработала правильно!"


def task__ods2clickhouse():
        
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
            # "com.clickhouse:clickhouse-jdbc:0.4.6"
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
    
    
    return "Data were arrived from ODS to table in Clickhouse"


dag = DAG(
    'spark_minio_pipeline',
    default_args=default_args,
    description='Test Spark and Minio connection',
    schedule_interval=None,
    catchup=False,
    tags=['test', 'spark', 'minio'],
)

# Task 1: Test Spark connection
# task_STG2ODS = PythonOperator(
#     task_id='Move_STG_to_ODS',
#     python_callable=test_spark_connection,
#     dag=dag,
# )


# Task 1: Test Spark connection
task_ODS2ClickHouse = PythonOperator(
    task_id='MOVE_ODS_to_ClickHouse',
    python_callable=task__ods2clickhouse,
    dag=dag,
)

# task_STG2ODS >> task_ODS2ClickHouse



    # spark = (
    #     SparkSession.builder
    #     .appName("customer-churn")
    #     .master("spark://spark-master:7077")
    #     # .config("spark.driver.host", "customer-churn-airflow-webserver-1")
    #     .config("spark.driver.host", "airflow-scheduler")
    #     .config("spark.driver.bindAddress", "0.0.0.0")
    #     .config("spark.driver.port", "37771")
    #     .config("spark.blockManager.port", "37772")
    #     .getOrCreate()
    # )











# -----------------
# Конфигурация переменных
# -----------------
# AWS_CONN_ID = "S3_CONNECTION"
# S3_BUCKET = Variable.get("S3_BUCKET")

# Поправил под MINIO
# AWS_CONN_ID = 'S3_CONNECTION' #"minio_connection"
# S3_BUCKET = Variable.get('my-bucket')
# S3_BUCKET = 'my-bucket' 

# MY_SURNAME = 'Kiryanov'
# MY_NAME = 'Aleksey'







# S3_KEY_MODEL_METRICS = f"{MY_SURNAME}/model_metrics.json"
# S3_KEY_PIPELINE_METRICS = f"{MY_SURNAME}/pipeline_metrics.json"


# -----------------
# Утилиты: работа с S3 через BytesIO
# -----------------
# def s3_read_csv(hook: S3Hook, bucket: str, key: str) -> pd.DataFrame:
#     buf = io.BytesIO()
#     hook.get_conn().download_fileobj(bucket, key, buf)
#     buf.seek(0)
#     return pd.read_csv(buf)


# def s3_write_csv(hook: S3Hook, df: pd.DataFrame, bucket: str, key: str) -> None:
#     buf = io.BytesIO()
#     df.to_csv(buf, index=False)
#     buf.seek(0)
#     hook.get_conn().upload_fileobj(buf, bucket, key)


# def s3_write_pickle(hook, obj, bucket, key):
#     """Сохраняет Python объект в pickle файл в MinIO"""
#     try:
#         # Сериализуем объект в bytes
#         pickle_buffer = BytesIO()
#         pickle.dump(obj, pickle_buffer)
#         pickle_buffer.seek(0)
        
#         # Загружаем в MinIO
#         hook.get_conn().upload_fileobj(
#             Fileobj=pickle_buffer,
#             Bucket=bucket,
#             Key=key
#         )
#         logging.info(f"Pickle файл {key} успешно загружен в бакет {bucket}")
#     except Exception as e:
#         logging.error(f"Ошибка при загрузке pickle файла {key}: {str(e)}")
#         raise


# def s3_read_pickle(hook: S3Hook, bucket: str, key: str):
#     """Читает объект из pickle формата из MinIO"""
#     buf = io.BytesIO()
#     hook.get_conn().download_fileobj(bucket, key, buf)
#     buf.seek(0)
#     return joblib.load(buf)

# def s3_write_json(hook: S3Hook, data, bucket: str, key: str) -> None:
#     buf = io.BytesIO()
#     json_data = json.dumps(data, indent=2, ensure_ascii=False).encode('utf-8')
#     buf.write(json_data)
#     buf.seek(0)
#     hook.get_conn().upload_fileobj(buf, bucket, key)

# # -----------------
# # Таски
# # -----------------


# def init_pipeline(**context):
#     start_ts = datetime.utcnow() #.isoformat()
#     logging.info(f"Запуск пайплайна: {start_ts}")
#     context["ti"].xcom_push(key="start_ts", value=start_ts)


# def collect_data(**context):
#     # Получаем hook для MinIO
#     hook = S3Hook(aws_conn_id=AWS_CONN_ID)

#     wine = load_wine()
#     X = pd.DataFrame(wine.data, columns=wine.feature_names)
#     y = wine.target

#     # небольшой препроцессинг
#     X = X.dropna()
#     X = X.astype('float32')
#     logging.info(f"Препроцессинг пройден успешно")

#     y_df = pd.DataFrame(y, columns=['target'])

#     s3_write_csv(hook, X, S3_BUCKET, f"{MY_SURNAME}/wine_features.csv")
#     s3_write_csv(hook, y_df, S3_BUCKET, f"{MY_SURNAME}/wine_target.csv")
    
#     logging.info(f"Данные успешно сохранены в MinIO: wine_features.csv, wine_target.csv")

#     # Передаем информацию о файлах в следующую таску
#     context["ti"].xcom_push(key="feature_file", value=f"{MY_SURNAME}/wine_features.csv")
#     context["ti"].xcom_push(key="target_file", value=f"{MY_SURNAME}/wine_target.csv")

#     pass

# def split_and_preprocess(**context):
#     hook = S3Hook(aws_conn_id=AWS_CONN_ID)
    
#     # Получаем имена файлов из предыдущей таски
#     feature_file = context["ti"].xcom_pull(task_ids="collect_data", key="feature_file")
#     target_file = context["ti"].xcom_pull(task_ids="collect_data", key="target_file")

#     X = s3_read_csv(hook, S3_BUCKET, feature_file)
#     y_df = s3_read_csv(hook, S3_BUCKET, target_file)
#     y = y_df['target'].values 
    
#     logging.info(f"Данные прочитаны из MinIO: X shape {X.shape}, y shape {y.shape}")


#     X_train, X_test, y_train, y_test = train_test_split(
#         X, 
#         y, 
#         test_size=0.2, 
#         random_state=42,
#         stratify=y 
#     )

#     scaler = StandardScaler()

#     X_train_scaled = scaler.fit_transform(X_train)
#     X_test_scaled = scaler.transform(X_test)


#     # Сохраняем обработанные данные в MinIO
#     X_train_df = pd.DataFrame(X_train_scaled, columns=X.columns)
#     X_test_df = pd.DataFrame(X_test_scaled, columns=X.columns)
#     y_train_df = pd.DataFrame(y_train, columns=['target'])
#     y_test_df = pd.DataFrame(y_test, columns=['target'])
    
#     s3_write_csv(hook, X_train_df, S3_BUCKET, f"{MY_SURNAME}/X_train_scaled.csv")
#     s3_write_csv(hook, X_test_df, S3_BUCKET, f"{MY_SURNAME}/X_test_scaled.csv")
#     s3_write_csv(hook, y_train_df, S3_BUCKET, f"{MY_SURNAME}/y_train.csv")
#     s3_write_csv(hook, y_test_df, S3_BUCKET, f"{MY_SURNAME}/y_test.csv")
    
#     logging.info(f"Обработанные данные сохранены в MinIO")
    
#     # Передаем информацию о файлах в следующую таску
#     context["ti"].xcom_push(key="X_train_file", value=f"{MY_SURNAME}/X_train_scaled.csv")
#     context["ti"].xcom_push(key="X_test_file", value=f"{MY_SURNAME}/X_test_scaled.csv")
#     context["ti"].xcom_push(key="y_train_file", value=f"{MY_SURNAME}/y_train.csv")
#     context["ti"].xcom_push(key="y_test_file", value=f"{MY_SURNAME}/y_test.csv")
#     logging.info(f"Данные готовы для обучения модели")

#     pass


# def train_model(**context):
#     hook = S3Hook(aws_conn_id=AWS_CONN_ID)

#     X_train_file = context["ti"].xcom_pull(task_ids="split_and_preprocess", key="X_train_file")
#     X_test_file = context["ti"].xcom_pull(task_ids="split_and_preprocess", key="X_test_file")
#     y_train_file = context["ti"].xcom_pull(task_ids="split_and_preprocess", key="y_train_file")
#     y_test_file = context["ti"].xcom_pull(task_ids="split_and_preprocess", key="y_test_file")


#     X_train_scaled = s3_read_csv(hook, S3_BUCKET, X_train_file)
#     X_test_scaled = s3_read_csv(hook, S3_BUCKET, X_test_file)
#     y_train = s3_read_csv(hook, S3_BUCKET, y_train_file)
#     y_test = s3_read_csv(hook, S3_BUCKET, y_test_file)


#     start_ts = datetime.utcnow() #.isoformat()
#     logging.info(f"Старт обучения модели: {start_ts}")


#     model = LogisticRegression(
#     random_state=42, 
#     max_iter=1000,
#     multi_class='multinomial'
#     )

#     model.fit(X_train_scaled, y_train)

#     end_ts = datetime.utcnow() #.isoformat()
#     logging.info(f"Завершение обучения модели: {end_ts}")
#     logging.info(f"Модель обучалась за {end_ts - start_ts} секунд")
#     model_time = end_ts - start_ts

#     y_pred = model.predict(X_test_scaled)
#     y_pred_proba = model.predict_proba(X_test_scaled)

#     y_pred = pd.DataFrame({'y_pred': y_pred})

#     s3_write_pickle(hook, model, S3_BUCKET, f"{MY_SURNAME}/model.pkl")
#     s3_write_csv(hook, y_pred, S3_BUCKET, f"{MY_SURNAME}/y_pred.csv")

#     logging.info(f"Модель и прогноз сохранены")

#     context["ti"].xcom_push(key="y_pred", value=f"{MY_SURNAME}/y_pred.csv")
#     context["ti"].xcom_push(key="y_test_file", value=f"{MY_SURNAME}/y_test.csv")
#     context["ti"].xcom_push(key="model_time_file", value=model_time)

#     pass


# def collect_metrics_model(**context):
#     hook = S3Hook(aws_conn_id=AWS_CONN_ID)

#     y_pred_file = context["ti"].xcom_pull(task_ids="train_model", key="y_pred")
#     y_test_file = context["ti"].xcom_pull(task_ids="split_and_preprocess", key="y_test_file")
    

#     y_test = s3_read_csv(hook, S3_BUCKET, y_test_file)
#     y_pred = s3_read_csv(hook, S3_BUCKET, y_pred_file)

#     accuracy = accuracy_score(y_test, y_pred)

#     model_metrics = {
#         'model_training_time': accuracy,
#         'model': 'LogisticRegression'
#         }

#     s3_write_json(hook, model_metrics, S3_BUCKET, f"{MY_SURNAME}/model_metrics.json")

#     logging.info(f"Файл с метриками модели успешно сохранен")

#     pass

# def collect_metrics_pipeline(**context):
#     hook = S3Hook(aws_conn_id=AWS_CONN_ID)

#     model_time = context["ti"].xcom_pull(task_ids="train_model", key="model_time_file")
#     start_ts = context["ti"].xcom_pull(task_ids="init_pipeline", key="start_ts")

#     end_ts = datetime.utcnow()
#     pipeline_time = end_ts - start_ts

#     pipeline_metrics = {
#         'model_training_time': str(model_time), # в формате timedelta сохранить нельзя
#         'pipeline_time': str(pipeline_time)
#         }

#     s3_write_json(hook, pipeline_metrics, S3_BUCKET, f"{MY_SURNAME}/pipeline_metrics.json")

#     logging.info(f"Файл с метриками пайплайна успешно сохранен")
#     logging.info(f"Pipeline успешно завершен!")

#     pass


# default_args = {
#     "owner": f"{MY_NAME} {MY_SURNAME}",
#     "retries": 1
#     }

# with DAG(
#     dag_id="hw1",
#     default_args=default_args,
#     start_date=days_ago(1),
#     schedule_interval="@daily", # вроде как по расписанию не было никаких требований
#     catchup=False,
#     tags=["mlops"],
# ) as dag:

#     t1 = PythonOperator(task_id="init_pipeline", python_callable=init_pipeline)
#     t2 = PythonOperator(task_id="collect_data", python_callable=collect_data)
#     t3 = PythonOperator(task_id="split_and_preprocess", python_callable=split_and_preprocess)
#     t4 = PythonOperator(task_id="train_model", python_callable=train_model)
#     t5 = PythonOperator(task_id="collect_metrics_model", python_callable=collect_metrics_model)
#     t6 = PythonOperator(task_id="collect_metrics_pipeline", python_callable=collect_metrics_pipeline)


#     t1 >> t2 >> t3 >> t4 >> t5 >> t6
