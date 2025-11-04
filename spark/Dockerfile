# spark/Dockerfile
FROM bitnami/spark:3.5.1

USER root
# Put the Oracle JDBC driver jar into Spark's classpath.
# (Place ojdbc8.jar in the same folder as this Dockerfile before building.)
COPY ojdbc8.jar /opt/bitnami/spark/jars/ojdbc8.jar

# Your app code
WORKDIR /app
COPY kafka_to_oracle.py /app/kafka_to_oracle.py

