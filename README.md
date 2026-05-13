# customer-churn


Инструкция по поднятию сервиса:
- клонируем репозиторий
- в папке с файлом docker-compose.yaml необходимо запустить поднятие системы контейнеров через команду "docker compose up -d"
- после того как все образы будут скачены и сервис будет поднят необходимо зайти в Airflow (http://localhost:8080/home) и включить все DAG
- далее необходимо запустить main_dag (если он сам автоматически не запустился)
- по завершению работы main_dag необходимо пройти в Superset (http://localhost:8088/superset/welcome/) и далее выбрать вкладку "Dashboards", где будет необходимый дашборд


## Учётные данные сервисов

| Сервис            | Логин            | Пароль             | Назначение                   |
|-------------------|------------------|--------------------|------------------------------|
| Airflow           | aadmin           | aadmin123          | Веб-интерфейс и API          |
| PostgreSQL        | aadmin           | aadmin123          | База metadata (Superset)     |
| PostgreSQL        | airflow          | airflow123         | База airflow                 |
| ClickHouse        | clickhouseaadmin | clickhouseaadmin123| База customer_churn          |
| Superset          | supersetadmin    | supersetadmin123   | Веб-интерфейс                |
| MinIO (все ноды)  | minioadmin       | minioadmin123      | S3-хранилище и консоль       |



