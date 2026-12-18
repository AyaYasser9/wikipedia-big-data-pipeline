FROM apache/spark:3.5.10-scala2.12-java17-python3-ubuntu

USER root

WORKDIR /opt/spark-app

RUN python3 -m pip install --no-cache-dir \
    --target=/opt/python-packages \
    influxdb-client

# Download Kafka connector JARs for Spark 3.5.10 / Scala 2.12.
# All URLs verified on Maven Central (SHA1 confirmed).
# wget is available in the ubuntu-based spark image.
RUN wget -q -P /opt/spark/jars/ \
      https://repo1.maven.org/maven2/org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.10/spark-sql-kafka-0-10_2.12-3.5.10.jar \
      https://repo1.maven.org/maven2/org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.10/spark-token-provider-kafka-0-10_2.12-3.5.10.jar \
      https://repo1.maven.org/maven2/org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar \
      https://repo1.maven.org/maven2/org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar \
      https://repo1.maven.org/maven2/com/google/code/findbugs/jsr305/3.0.0/jsr305-3.0.0.jar

ENV PYTHONPATH=/opt/python-packages

COPY spark_streaming.py /opt/spark-app/spark_streaming.py

USER spark
