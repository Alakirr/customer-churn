# FROM apache/superset:latest
FROM apache/superset:4.1.1

# USER root

# # Обновление pip
# RUN pip install --upgrade pip

# # Установка clickhouse коннектора
# RUN pip install clickhouse-connect

# # Установка системных зависимостей
# RUN apt-get update && apt-get install -y \
#     build-essential \
#     libssl-dev \
#     libffi-dev \
#     python3-dev \
#     pkg-config && \
#     rm -rf /var/lib/apt/lists/*  # Очистка кэша apt

USER root

RUN pip install --no-cache-dir --upgrade pip && \
    pip install --no-cache-dir \
        clickhouse-connect \
        # clickhouse-sqlalchemy \
        psycopg2-binary

USER superset