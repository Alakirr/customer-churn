# import os
# import mlflow
# from mlflow import MlflowClient
# from mlflow.models import infer_signature

# import pandas as pd
# from sklearn.model_selection import train_test_split
# from sklearn.preprocessing import StandardScaler
# from sklearn.linear_model import LogisticRegression
# from sklearn.ensemble import RandomForestClassifier, GradientBoostingClassifier
# from sklearn.metrics import accuracy_score, precision_score, recall_score, f1_score
# from sklearn.datasets import load_wine
# import logging

# MY_NAME = "Aleksey"
# MY_SURNAME = "Kiryanov"
# EXPERIMENT_NAME = f"{MY_NAME}_{MY_SURNAME}"
# MLFLOW_TRACKING_URI = os.getenv("MLFLOW_TRACKING_URI")

# # AWS_CONN_ID = 'S3_CONNECTION' #"minio_connection"
# # S3_BUCKET = Variable.get('my-bucket')

# mlflow.set_tracking_uri("http://mlflow-service:5000")
# # mlflow.set_experiment("wine_evaluate_example")


# EXPERIMENT_NAME = "New_test"

# # Установим эксперимент (создаст, если не существует)
# experiment = mlflow.set_experiment(EXPERIMENT_NAME)
# print("Experiment:", experiment)

# # # Проверка через клиента
# client = MlflowClient()
# existing = client.get_experiment_by_name(EXPERIMENT_NAME)
# print("Existing:", existing)


# client = MlflowClient()
# latest = client.get_latest_versions("iris_rf_model", stages=["None"])[0]


# client.transition_model_version_stage(
#     name="iris_rf_model",
#     version=latest.version,
#     stage="Staging"
# )


# # Работа с Model Registry
# REGISTERED_NAME = "DiabetesRegressorDemo"

# # 1. Проверяем, есть ли зарегистрированная модель
# try:
#     client.get_registered_model(REGISTERED_NAME)
#     print(f"Модель {REGISTERED_NAME} уже существует")
# except Exception:
#     client.create_registered_model(REGISTERED_NAME)
#     print(f"Создана зарегистрированная модель {REGISTERED_NAME}")


# # 2. Добавляем новую версию
# run_id = best_uri.split("/")[1]  # runs:/<RUN_ID>/model
# mv = client.create_model_version(
#     name=REGISTERED_NAME,
#     source=mlflow.get_artifact_uri("model"),  # путь внутри рана
#     run_id=run_id,
# )
# print("Создана версия модели:", mv.version)



# # Родительский ран + дочерний (nested run) с infer_signature
# with mlflow.start_run(run_name="Parent") as parent:
#     # Общий артефакт
#     sample = X.head(10)
#     sample_path = "sample.csv"
#     sample.to_csv(sample_path, index=False)
#     mlflow.log_artifact(str(sample_path), artifact_path="experiment_assets")

#     # Дочерний ран
#     with mlflow.start_run(run_name="Child_HistGB", nested=True) as child:
#         hgb = HistGradientBoostingRegressor(random_state=42)
#         hgb.fit(X_train_scaled, y_train)
#         y_pred = hgb.predict(X_test_scaled)

#         metrics = {
#             "rmse": float(np.sqrt(mean_squared_error(y_test, y_pred))),
#             "mae":  float(median_absolute_error(y_test, y_pred)),
#             "r2":   float(r2_score(y_test, y_pred))
#         }
#         mlflow.log_metrics(metrics)

#         signature = infer_signature(X_test_scaled, y_pred)
#         mlflow.sklearn.log_model(hgb, "model", signature=signature, input_example=X_test_scaled[:2])

#         print("Child run:", child.info.run_id)

#     print("Parent run:", parent.info.run_id)



# # 3. Переводим в Staging
# client.transition_model_version_stage(
#     name=REGISTERED_NAME,
#     version=mv.version,

#     stage="Staging",
#     archive_existing_versions=False
# )
# print("Версия", mv.version, "переведена в Staging")

# # 4. Переводим в Production
# client.transition_model_version_stage(
#     name=REGISTERED_NAME,
#     version=mv.version,
#     stage="Production",
#     archive_existing_versions=True
# )
# print("Версия", mv.version, "переведена в Production")



# def prepare_data():
#     ### Ваш код здесь.
#     wine = load_wine()
#     X = pd.DataFrame(wine.data, columns=wine.feature_names)
#     y = wine.target

#     # небольшой препроцессинг
#     X = X.dropna()
#     X = X.astype('float32')
#     logging.info(f"Препроцессинг пройден успешно")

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

#     X_train_df = pd.DataFrame(X_train_scaled, columns=X.columns)
#     X_test_df = pd.DataFrame(X_test_scaled, columns=X.columns)
#     y_train_df = pd.DataFrame(y_train, columns=['target'])
#     y_test_df = pd.DataFrame(y_test, columns=['target'])

#     pass


# def train_and_log(name, model, X_train, y_train, X_test, y_test):
#     ### Ваш код здесь.




#     accuracy = float(accuracy_score(y_true=y_test, y_pred=y_pred))
#     precision = float(precision_score(y_true=y_test, y_pred=y_pred, average='weighted'))
#     recall = float(recall_score(y_true=y_test, y_pred=y_pred, average='weighted'))
#     f1 = float(f1_score(y_true=y_test, y_pred=y_pred, average='weighted'))
#     pass


# def main():


#     mlflow.set_tracking_uri(MLFLOW_TRACKING_URI)
#     mlflow.set_experiment(EXPERIMENT_NAME)

#     ### Ваш код здесь.
#     pass


# if __name__ == "__main__":
#     main()
