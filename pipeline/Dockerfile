FROM maven:3.9.6-eclipse-temurin-17 AS build
WORKDIR /src

# separate dependency download layer for caching
COPY pom.xml .
RUN mvn -q -e -DskipTests dependency:go-offline

# copy sources afterwards (keeps cache long)
COPY src ./src
RUN mvn -q -e -DskipTests package

# -------------- Runtime Stage ---------------- #
FROM flink:1.18.1-scala_2.12-java17
WORKDIR /jars

# copy final artefact to flink lib dir
COPY --from=build /src/target/flink-kafka-to-iceberg-1.0-SNAPSHOT.jar flink-kafka-to-iceberg-1.0-SNAPSHOT.jar

ENV ICEBERG_VERSION=1.9.2 \
    FLINK_VERSION=1.18.1 \
    FLINK_RUNTIME_VERSION=1.18 \
    AWS_SDK_VERSION=2.25.66 \
    HADOOP_VERSION=3.3.6

USER root

RUN set -ex && mkdir -p /opt/flink/lib && \
    \
    ### --- Iceberg runtime for Flink 1.18 ---
    wget -q https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-flink-runtime-${FLINK_RUNTIME_VERSION}/${ICEBERG_VERSION}/iceberg-flink-runtime-${FLINK_RUNTIME_VERSION}-${ICEBERG_VERSION}.jar \
        -P /opt/flink/lib/ && \
    \
    ### --- Iceberg Nessie connector ---
    wget -q https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-nessie/${ICEBERG_VERSION}/iceberg-nessie-${ICEBERG_VERSION}.jar \
        -P /opt/flink/lib/ && \
    \
    ### --- Hadoop AWS connector (mandatory for S3A URI resolution) ---
    wget -q https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/${HADOOP_VERSION}/hadoop-aws-${HADOOP_VERSION}.jar \
        -P /opt/flink/lib/ && \
    \
    ### --- AWS SDK v2 BUNDLE (required for Iceberg S3FileIO) ---
    wget -q https://repo1.maven.org/maven2/software/amazon/awssdk/bundle/${AWS_SDK_VERSION}/bundle-${AWS_SDK_VERSION}.jar \
        -P /opt/flink/lib/ && \
    \
    ### --- Optional: Avro ---
    wget -q https://repo1.maven.org/maven2/org/apache/avro/avro/1.11.1/avro-1.11.1.jar \
        -P /opt/flink/lib/ && \
    # --- Hadoop core for Iceberg S3
    wget -q https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-common/${HADOOP_VERSION}/hadoop-common-${HADOOP_VERSION}.jar -P /opt/flink/lib/ && \
    wget -q https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-hdfs/${HADOOP_VERSION}/hadoop-hdfs-${HADOOP_VERSION}.jar -P /opt/flink/lib/ && \
    wget -q https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-auth/${HADOOP_VERSION}/hadoop-auth-${HADOOP_VERSION}.jar -P /opt/flink/lib/ && \
    wget -q https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-mapreduce-client-core/${HADOOP_VERSION}/hadoop-mapreduce-client-core-${HADOOP_VERSION}.jar -P /opt/flink/lib/ && \
    wget -q https://repo1.maven.org/maven2/org/apache/hadoop/thirdparty/hadoop-shaded-guava/1.1.1/hadoop-shaded-guava-1.1.1.jar -P /opt/flink/lib/ && \
    # Woodstox for Iceberg JSON parsing
    wget -q https://repo1.maven.org/maven2/com/fasterxml/woodstox/woodstox-core/6.5.1/woodstox-core-6.5.1.jar -P /opt/flink/lib/ && \
    wget -q https://repo1.maven.org/maven2/org/codehaus/woodstox/stax2-api/4.2.1/stax2-api-4.2.1.jar -P /opt/flink/lib/ && \ 
    # Clean temporary files
    rm -rf /var/lib/apt/lists/* /tmp/*

USER flink

EXPOSE 8081 6123

WORKDIR /opt/flink
ENTRYPOINT ["/docker-entrypoint.sh"]
CMD ["help"]
