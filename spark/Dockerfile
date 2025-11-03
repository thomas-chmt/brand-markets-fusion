# Official Apache Spark image (tag exists)
FROM apache/spark:3.5.1

# Install pip + Python libs needed by fusion_job.py
USER root
RUN apt-get update && apt-get install -y python3-pip && rm -rf /var/lib/apt/lists/*
COPY requirements.txt /tmp/requirements.txt
RUN pip3 install --no-cache-dir -r /tmp/requirements.txt

# Workdir contains your Spark job
WORKDIR /app/spark

# Run the job with Kafka connector for Spark 3.5.x
CMD ["/opt/spark/bin/spark-submit","--packages","org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1","fusion_job.py"]
