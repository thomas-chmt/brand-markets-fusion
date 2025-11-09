FROM bitnami/spark:3.5.1
USER root
COPY ojdbc8.jar /opt/bitnami/spark/jars/ojdbc8.jar
WORKDIR /app
COPY kafka_to_oracle.py /app/kafka_to_oracle.py

