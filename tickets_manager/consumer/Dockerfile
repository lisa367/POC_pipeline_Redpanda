FROM bitnamilegacy/spark:3.5
# FROM bitnami/spark:latest

WORKDIR /consumer_app

COPY . .

RUN pip install --no-cache-dir -r requirements.txt


CMD ["spark-submit", "--master", "spark://spark-master:7077", "--packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0", "streaming_pipeline.py"]