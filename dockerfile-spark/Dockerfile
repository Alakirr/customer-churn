FROM andreper/spark-worker:latest

RUN apt-get update && \
    apt-get install -y python3-pip && \
    python3 -m pip install --no-cache-dir --break-system-packages \
    scikit-learn==1.6.1 \
    xgboost==2.0.3 \
    pandas