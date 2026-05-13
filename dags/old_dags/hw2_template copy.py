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

# # Конфигурация
# MY_NAME = "Aleksey"  # Ваш ник в телеграм
# TG_NICKNAME = "Alakirr"
# MY_SURNAME = "Kiryanov"
# EXPERIMENT_NAME = f"{MY_SURNAME}_a"
# MLFLOW_TRACKING_URI = "http://mlflow-service:5000"  # URI внутри докер сети



# def prepare_data():
#     logging.info("Загрузка и подготовка данных...")
    
#     wine = load_wine()
#     X = pd.DataFrame(wine.data, columns=wine.feature_names)
#     y = wine.target

#     X = X.dropna()
#     X = X.astype('float32')
#     logging.info(f"Препроцессинг пройден успешно. Размер данных: {X.shape}")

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
    
#     logging.info(f"Данные подготовлены. Train: {X_train_df.shape}, Test: {X_test_df.shape}")
    
#     return X_train_df, X_test_df, y_train, y_test, scaler


# def train_and_log(name, model, params, X_train, y_train, X_test, y_test):
    
#     with mlflow.start_run(run_name=name, nested=True) as child_run:
#         logging.info(f"Обучение модели: {name}")
        
#         model.fit(X_train, y_train)
        
#         y_pred = model.predict(X_test)
        
#         accuracy = float(accuracy_score(y_true=y_test, y_pred=y_pred))
#         precision = float(precision_score(y_true=y_test, y_pred=y_pred, average='weighted'))
#         recall = float(recall_score(y_true=y_test, y_pred=y_pred, average='weighted'))
#         f1 = float(f1_score(y_true=y_test, y_pred=y_pred, average='weighted'))
        
#         mlflow.log_params(params)
        
#         mlflow.log_metrics({
#             "accuracy": accuracy,
#             "precision": precision,
#             "recall": recall,
#             "f1_score": f1
#         })
        
#         # Создание signature и логирование модели
#         signature = infer_signature(X_test, y_pred)
#         input_example = X_test.iloc[:2]
        
#         mlflow.sklearn.log_model(
#             sk_model=model,
#             artifact_path="model",
#             signature=signature,
#             input_example=input_example
#         )
        
#         logging.info(f"Модель {name} обучена и залогирована. Accuracy: {accuracy:.4f}")
        
#         return accuracy, child_run.info.run_id


# def main():
#     X_train, X_test, y_train, y_test, scaler = prepare_data()
    
#     # Настройка MLflow
#     mlflow.set_tracking_uri(MLFLOW_TRACKING_URI)
    
#     # Создание/получение эксперимента
#     client = MlflowClient()
#     existing_experiment = client.get_experiment_by_name(EXPERIMENT_NAME)
    
#     # Проверяем есть ли такой эксперимент или нет
#     if existing_experiment is None:
#         experiment_id = client.create_experiment(EXPERIMENT_NAME)
#         logging.info(f"Создан новый эксперимент: {EXPERIMENT_NAME}")
#     else:
#         experiment_id = existing_experiment.experiment_id
#         logging.info(f"Используется существующий эксперимент: {EXPERIMENT_NAME}")
    
#     mlflow.set_experiment(EXPERIMENT_NAME)
    
#     # Модели для обучения
#     models = [
#         {
#             "name": "LogisticRegression",
#             "model": LogisticRegression(random_state=42),
#             "params": {"random_state": 42, "max_iter": 1000}
#         },
#         {
#             "name": "RandomForest", 
#             "model": RandomForestClassifier(random_state=42),
#             "params": {"random_state": 42, "n_estimators": 100}
#         },
#         {
#             "name": "GradientBoosting",
#             "model": GradientBoostingClassifier(random_state=42),
#             "params": {"random_state": 42, "n_estimators": 100}
#         }
#     ]
    
#     best_metric = -1
#     best_model_name = ""
#     best_run_id = ""
    
#     # Parent run с nested runs
#     with mlflow.start_run(run_name=TG_NICKNAME) as parent_run:
#         logging.info(f"Запущен parent run: {TG_NICKNAME}")
        
#         mlflow.log_param("dataset", "wine")
#         mlflow.log_param("train_size", len(X_train))
#         mlflow.log_param("test_size", len(X_test))
#         mlflow.log_param("features", X_train.shape[1])
        
#         # Обучение моделей в child runs
#         for model_info in models:
#             accuracy, run_id = train_and_log(
#                 name=model_info["name"],
#                 model=model_info["model"],
#                 params=model_info["params"],
#                 X_train=X_train,
#                 y_train=y_train,
#                 X_test=X_test,
#                 y_test=y_test
#             )
            
#             # Сравнение метрик для выбора лучшей модели
#             if accuracy > best_metric:
#                 best_metric = accuracy
#                 best_model_name = model_info["name"]
#                 best_run_id = run_id
        
#         logging.info(f"Лучшая модель: {best_model_name} с accuracy: {best_metric:.4f}")
        
#         # Регистрация лучшей модели
#         registered_name = f"LogReg_{MY_SURNAME}"  # Используем указанный формат имени
        
#         try:
#             client.get_registered_model(registered_name)
#             logging.info(f"Модель {registered_name} уже существует")
#         except Exception:
#             client.create_registered_model(registered_name)
#             logging.info(f"Создана зарегистрированная модель {registered_name}")
        
#         # Добавление новой версии
#         model_uri = f"runs:/{best_run_id}/model"
#         model_version = client.create_model_version(
#             name=registered_name,
#             source=model_uri,
#             run_id=best_run_id
#         )
        
#         logging.info(f"Создана версия модели: {model_version.version}")
        
#         # Перевод версии в стадию Staging
#         client.transition_model_version_stage(
#             name=registered_name,
#             version=model_version.version,
#             stage="Staging"
#         )
        
#         logging.info(f"Версия {model_version.version} переведена в Staging")
        
#         print("\n" + "="*50)
#         print(f"ЛУЧШАЯ МОДЕЛЬ: {best_model_name}")
#         print(f"Accuracy: {best_metric:.4f}")
#         print(f"Зарегистрирована как: {registered_name}")
#         print(f"Версия: {model_version.version} (Staging)")
#         print("="*50)


# if __name__ == "__main__":
#     main()