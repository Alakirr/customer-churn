# import io
# import os
# import logging
# from datetime import datetime
# import joblib
# from io import BytesIO
# import json

# import pandas as pd
# import pickle
# from sklearn.model_selection import train_test_split
# from sklearn.preprocessing import StandardScaler
# from sklearn.linear_model import LogisticRegression
# from sklearn.ensemble import RandomForestClassifier, GradientBoostingClassifier
# from sklearn.metrics import accuracy_score, precision_score, recall_score, f1_score
# from sklearn.datasets import load_wine

# import mlflow
# from mlflow import MlflowClient
# from mlflow.models import infer_signature

# from airflow import DAG
# from airflow.models import Variable
# from airflow.operators.python import PythonOperator
# from airflow.operators.bash import BashOperator
# from airflow.utils.dates import days_ago
# from airflow.providers.amazon.aws.hooks.s3 import S3Hook




# # -----------------
# # Конфигурация переменных
# # -----------------
# AWS_CONN_ID = "S3_CONNECTION" #"minio_connection"
# MY_NAME = 'Aleksey'
# MY_SURNAME = 'Kiryanov'
# TG_NICKNAME = 'Alakirr'
# MLFLOW_EXPERIMENT_NAME = f"{MY_SURNAME}{MY_NAME[0]}_Final"
# EXPERIMENT_NAME = f'{MY_SURNAME}_A'

# # в Minio делал имя бакета "my-bucket", тк Minio не разрешает использовать название S3_bucket (нижнее подчеркивание и заглавная буква)
# # S3_BUCKET = Variable.get("my-bucket")
# S3_BUCKET = Variable.get("S3_BUCKET")

# MLFLOW_TRACKING_URI = Variable.get("MLFLOW_TRACKING_URI")
# AWS_ACCESS_KEY_ID = Variable.get("AWS_ACCESS_KEY_ID")
# AWS_SECRET_ACCESS_KEY = Variable.get("AWS_SECRET_ACCESS_KEY")
# AWS_ENDPOINT_URL = Variable.get("AWS_ENDPOINT_URL") # добавил, тк строю проект через Minio
# # MLFLOW_TRACKING_URI = 'http://mlflow-service:5000'


# # -----------------
# # Утилиты: работа с S3 через BytesIO
# # -----------------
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
#     pass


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


# def train_and_log(name, model, params, X_train, y_train, X_test, y_test):  
#     with mlflow.start_run(run_name=name, nested=True) as child_run:

#         logging.info(f'Обучение модели: {name}')

#         model.fit(X_train, y_train)
#         y_pred = model.predict(X_test)

#         accuracy = float(accuracy_score(y_true=y_test, y_pred=y_pred))
#         precision = float(precision_score(y_true=y_test, y_pred=y_pred, average='weighted'))
#         recall = float(recall_score(y_true=y_test, y_pred=y_pred, average='weighted'))
#         f1 = float(f1_score(y_true=y_test, y_pred=y_pred, average='weighted'))

#         mlflow.log_params(params)

#         mlflow.log_metrics({
#             'accuracy': accuracy,
#             'precision': precision,
#             'recall': recall,
#             'f1_score': f1
#         })

#         signature = infer_signature(X_test, y_pred)
#         input_example = X_test.iloc[:2]
       
#         mlflow.sklearn.log_model(
#             sk_model=model,
#             artifact_path="model",
#             signature=signature,
#             input_example=input_example
#         )

#         logging.info(f'Модель {name} обучена и залогирована')
        
#         return accuracy, child_run.info.run_id

# # -----------------
# # Таски
# # -----------------
# def init_pipeline(**context):
#     start_ts = datetime.utcnow().isoformat()
#     logging.info(f"pipeline_start={start_ts}")
#     context["ti"].xcom_push(key="start_ts", value=start_ts)


# def collect_data(**context):
#     # Получаем hook для MinIO
#     hook = S3Hook(aws_conn_id=AWS_CONN_ID)

#     wine = load_wine()
#     X = pd.DataFrame(wine.data, columns=wine.feature_names)
#     y = wine.target
#     logging.info(f"Сбор данных пройден успешно")

#     # небольшой препроцессинг
#     X = X.dropna()
#     X = X.astype('float32')
#     logging.info(f"Препроцессинг пройден успешно")

#     y_df = pd.DataFrame(y, columns=['target'])
#     print('-' * 20)
#     print('S3_BUCKET:', S3_BUCKET)
#     print('-' * 20)
#     print('AWS_CONN_ID:', AWS_CONN_ID)
#     print('-' * 20)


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


# def train_and_log_mlflow(
#     AWS_ACCESS_KEY_ID,
#     AWS_SECRET_ACCESS_KEY,
#     AWS_DEFAULT_REGION,
#     AWS_ENDPOINT_URL,
#     **context,
# ):
#     hook = S3Hook(aws_conn_id=AWS_CONN_ID)

#     os.environ["AWS_ACCESS_KEY_ID"] = AWS_ACCESS_KEY_ID
#     os.environ["AWS_SECRET_ACCESS_KEY"] = AWS_SECRET_ACCESS_KEY
#     os.environ["AWS_DEFAULT_REGION"] = AWS_DEFAULT_REGION
#     os.environ["AWS_ENDPOINT_URL"] = AWS_ENDPOINT_URL

#     X_train_file = context["ti"].xcom_pull(task_ids="split_and_preprocess", key="X_train_file")
#     X_test_file = context["ti"].xcom_pull(task_ids="split_and_preprocess", key="X_test_file")
#     y_train_file = context["ti"].xcom_pull(task_ids="split_and_preprocess", key="y_train_file")
#     y_test_file = context["ti"].xcom_pull(task_ids="split_and_preprocess", key="y_test_file")

#     X_train = s3_read_csv(hook, S3_BUCKET, X_train_file)
#     X_test = s3_read_csv(hook, S3_BUCKET, X_test_file)
#     y_train = s3_read_csv(hook, S3_BUCKET, y_train_file)
#     y_test = s3_read_csv(hook, S3_BUCKET, y_test_file)
    
#     mlflow.set_tracking_uri(MLFLOW_TRACKING_URI)
    
#     client = MlflowClient()
#     existing_experiment = client.get_experiment_by_name(EXPERIMENT_NAME)
    
#     if existing_experiment is None:
#         experiment_id = client.create_experiment(EXPERIMENT_NAME)
#         logging.info(f'Создан новый эксперимент: {EXPERIMENT_NAME}')
#     else:
#         experiment_id = existing_experiment.experiment_id
#         logging.info(f'Используется существующий эксперимент: {EXPERIMENT_NAME}')
#     mlflow.set_experiment(EXPERIMENT_NAME)
    
#     models = [
#         {
#             'name': 'LogisticRegression',
#             'model': LogisticRegression(random_state=42),
#             'params': {'random_state': 42, 'max_iter': 1000}
#         },
#         {
#             'name': 'RandomForest', 
#             'model': RandomForestClassifier(random_state=42),
#             'params': {'random_state': 42, 'n_estimators': 100}
#         },
#         {
#             'name': 'GradientBoosting',
#             'model': GradientBoostingClassifier(random_state=42),
#             'params': {'random_state': 42, 'n_estimators': 100}
#         }
#     ]

#     # добавляю параметры, чтобы лучшую модель вывести
#     best_metric = -1
#     best_model_name = ''
#     best_run_id = ''

#     with mlflow.start_run(run_name=TG_NICKNAME) as parent_run:

#         mlflow.log_param('dataset', 'wine')
#         mlflow.log_param('train_size', len(X_train))
#         mlflow.log_param('test_size', len(X_test))
#         mlflow.log_param('features', X_train.shape[1])
        
#         # Обучение моделей в child runs
#         for model_info in models:
#             accuracy, run_id = train_and_log(
#                 name=model_info['name'],
#                 model=model_info['model'],
#                 params=model_info['params'],
#                 X_train=X_train,
#                 y_train=y_train,
#                 X_test=X_test,
#                 y_test=y_test
#             )
            
#             # Сравнение метрик для выбора лучшей модели
#             if accuracy > best_metric:
#                 best_metric = accuracy
#                 best_model_name = model_info['name']
#                 best_run_id = run_id
        
#         logging.info(f'Лучшая модель: {best_model_name} с accuracy: {best_metric}')
        
#         registered_name = f'LogReg_{MY_SURNAME}'
        
#         try:
#             client.get_registered_model(registered_name)
#             logging.info(f'Модель {registered_name} уже существует')
#         except Exception:
#             client.create_registered_model(registered_name)
#             logging.info(f'Создана зарегистрированная модель {registered_name}')
        
#         # Добавление новой версии
#         model_uri = f'runs:/{best_run_id}/model'

#         model_version = client.create_model_version(
#             name=registered_name,
#             source=model_uri,
#             run_id=best_run_id
#         )
        
#         logging.info(f'Создана версия модели: {model_version.version}')
        
#         # Перевод версии в стадию Staging
#         client.transition_model_version_stage(
#             name=registered_name,
#             version=model_version.version,
#             stage='Staging'
#         )
        
#         logging.info(f'Версия {model_version.version} переведена в Staging')
        
#         print(f'Лучшая модель: {best_model_name}')
#         print(f'Версия: {model_version.version} (Staging)')
#         print('model_uri:', model_uri)

#         return model_uri # возвращаем адрес лучшей модели



# def serve_model(**context): # вроде и не требуется заполнять функцию, если есть bashoperator
#     pass



# default_args = {"owner": f"{MY_NAME} {MY_SURNAME}", "retries": 1}

# with DAG(
#     dag_id="hw3",
#     default_args=default_args,
#     start_date=days_ago(1),
#     schedule_interval="@daily",
#     catchup=False,
#     tags=["mlops"],
# ) as dag:

#     init_pipeline = PythonOperator(task_id="init_pipeline", python_callable=init_pipeline)
#     collect_data = PythonOperator(task_id="collect_data", python_callable=collect_data)
#     split_and_preprocess = PythonOperator(task_id="split_and_preprocess", python_callable=split_and_preprocess)
#     train_and_log_mlflow = PythonOperator(
#         task_id="train_and_log_mlflow",
#         python_callable=train_and_log_mlflow,
#         op_kwargs={
#             "AWS_ACCESS_KEY_ID": AWS_ACCESS_KEY_ID,
#             "AWS_SECRET_ACCESS_KEY": AWS_SECRET_ACCESS_KEY,
#             "AWS_DEFAULT_REGION": "ru-central1",
#             "AWS_ENDPOINT_URL": Variable.get("AWS_ENDPOINT_URL") # AWS_ENDPOINT_URL # "https://storage.yandexcloud.net",
#         },
#     )
    
#     # Возникли проблемы с типами переменных, так что пришлось выкручиваться (необходимо было также передавать названия полей и стандартизировать типы данных)
#     serve_model = BashOperator(
#         task_id="serve_model",
#         bash_command=(
#             "export PATH=$PATH:/home/airflow/.local/bin\n"
#             "MODEL_URI={{ ti.xcom_pull(task_ids='train_and_log_mlflow') | trim | replace(\"'\", \"\") }}\n"
#             "echo Using MODEL_URI=$MODEL_URI\n"
#             "mlflow models serve "
#             "--model-uri $MODEL_URI "
#             "--host 0.0.0.0 --port 5001 --no-conda &\n"
#             "SERVER_PID=$!\n"
#             "sleep 10\n"
#             "curl --fail -X POST http://127.0.0.1:5001/invocations "
#             "-H 'Content-Type: application/json' "
#             "-d '{\n"
#             "  \"dataframe_split\": {\n"
#             "    \"columns\": [\"alcohol\", \"malic_acid\", \"ash\", \"alcalinity_of_ash\", \"magnesium\", \"total_phenols\", \"flavanoids\", \"nonflavanoid_phenols\", \"proanthocyanins\", \"color_intensity\", \"hue\", \"od280/od315_of_diluted_wines\", \"proline\"],\n"
#             "    \"data\": [[13.2, 2.77, 2.51, 18.5, 96.6, 1.04, 2.55, 0.57, 1.47, 6.2, 1.05, 3.33, 985.0]]\n"
#             "  }\n"
#             "}'\n"
#             "\necho ВСЕ ОТРАБОТАЛО!\n"
#             "STATUS=$?\n"
#             "kill $SERVER_PID || true\n"
#             "exit $STATUS\n"
#         ),
#         env={
#             "MLFLOW_TRACKING_URI":  Variable.get("MLFLOW_TRACKING_URI"),
#             "AWS_ACCESS_KEY_ID": Variable.get("AWS_ACCESS_KEY_ID"),
#             "AWS_SECRET_ACCESS_KEY":  Variable.get("AWS_SECRET_ACCESS_KEY"),
#             "AWS_DEFAULT_REGION": "ru-central1",
#             "AWS_ENDPOINT_URL": Variable.get("AWS_ENDPOINT_URL"), # AWS_ENDPOINT_URL # "https://storage.yandexcloud.net",
#             "MLFLOW_S3_ENDPOINT_URL": Variable.get("AWS_ENDPOINT_URL")
            
#         },
#     )


#     init_pipeline >> collect_data >> split_and_preprocess >> train_and_log_mlflow >> serve_model
