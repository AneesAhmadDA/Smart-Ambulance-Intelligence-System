FROM spark:3.5.8

USER root

# ============================================================
# Spark Structured Streaming - Kafka dependencies
# ============================================================

RUN curl -fL \
    https://repo1.maven.org/maven2/org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.8/spark-sql-kafka-0-10_2.12-3.5.8.jar \
    -o /opt/spark/jars/spark-sql-kafka-0-10_2.12-3.5.8.jar && \
    \
    curl -fL \
    https://repo1.maven.org/maven2/org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.8/spark-token-provider-kafka-0-10_2.12-3.5.8.jar \
    -o /opt/spark/jars/spark-token-provider-kafka-0-10_2.12-3.5.8.jar && \
    \
    curl -fL \
    https://repo1.maven.org/maven2/org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar \
    -o /opt/spark/jars/kafka-clients-3.4.1.jar && \
    \
    curl -fL \
    https://repo1.maven.org/maven2/org/lz4/lz4-java/1.8.0/lz4-java-1.8.0.jar \
    -o /opt/spark/jars/lz4-java-1.8.0.jar && \
    \
    curl -fL \
    https://repo1.maven.org/maven2/org/xerial/snappy/snappy-java/1.1.10.4/snappy-java-1.1.10.4.jar \
    -o /opt/spark/jars/snappy-java-1.1.10.4.jar && \
    \
    curl -fL \
    https://repo1.maven.org/maven2/org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar \
    -o /opt/spark/jars/commons-pool2-2.11.1.jar && \
    \
    curl -fL \
    https://repo1.maven.org/maven2/com/github/luben/zstd-jni/1.5.2-1/zstd-jni-1.5.2-1.jar \
    -o /opt/spark/jars/zstd-jni-1.5.2-1.jar

# ============================================================
# PostgreSQL JDBC Driver
# ============================================================

RUN curl -fL \
    https://repo1.maven.org/maven2/org/postgresql/postgresql/42.7.8/postgresql-42.7.8.jar \
    -o /opt/spark/jars/postgresql-42.7.8.jar

# ============================================================
# Verify required JDBC / Kafka dependencies
# ============================================================

RUN test -f /opt/spark/jars/spark-sql-kafka-0-10_2.12-3.5.8.jar && \
    test -f /opt/spark/jars/spark-token-provider-kafka-0-10_2.12-3.5.8.jar && \
    test -f /opt/spark/jars/kafka-clients-3.4.1.jar && \
    test -f /opt/spark/jars/postgresql-42.7.8.jar && \
    echo "============================================" && \
    echo "Spark Kafka + PostgreSQL JDBC dependencies" && \
    echo "installed successfully" && \
    echo "============================================"

USER spark