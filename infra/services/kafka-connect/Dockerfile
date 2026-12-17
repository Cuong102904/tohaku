# Stage 1: the card_issuing_country Debezium converter, built from source (decisions/014, Lát B §3.3).
FROM maven:3.9-eclipse-temurin-21@sha256:99e61abcff91a9b1333463bd8451fb18495d6eba9250ac66a338b518f8278320 AS converter
WORKDIR /src
COPY pipelines/ingestion/debezium/converters/pom.xml pom.xml
COPY pipelines/ingestion/debezium/converters/src src
RUN mvn -B -q verify

FROM apache/kafka:4.1.1@sha256:0bc1bb2478f45b6cea78864df86acdc11e8df2c5172477819a4d12942cbe5d40
USER root
ADD --checksum=sha256:db1492e95a7ee95cd5e0a969875c0d4f0ef6413148d750351a41cc71d775f59a https://github.com/prometheus/jmx_exporter/releases/download/1.4.0/jmx_prometheus_javaagent-1.4.0.jar /opt/jmx/agent.jar
ADD --checksum=sha256:3664f6b2cb8e3f09ffad2f4e4d97749a3d4d5820efc83141c1e27956d1a0fcdd https://repo.maven.apache.org/maven2/io/debezium/debezium-connector-postgres/3.3.2.Final/debezium-connector-postgres-3.3.2.Final-plugin.tar.gz /tmp/plugin.tar.gz
ADD --checksum=sha256:1c28bb0fc4e737f56bba389a936535565607d89502458d5f28bbe4c02ac4bb3a https://repo.maven.apache.org/maven2/io/apicurio/apicurio-registry-distro-connect-converter/3.3.3/apicurio-registry-distro-connect-converter-3.3.3.tar.gz /tmp/apicurio.tar.gz
RUN mkdir -p /opt/kafka/plugins/apicurio-converter && tar -xzf /tmp/apicurio.tar.gz -C /opt/kafka/plugins/apicurio-converter && rm /tmp/apicurio.tar.gz
RUN mkdir -p /opt/kafka/plugins/debezium-postgres && tar -xzf /tmp/plugin.tar.gz -C /opt/kafka/plugins/debezium-postgres --strip-components=1 && rm /tmp/plugin.tar.gz && chmod 644 /opt/jmx/agent.jar
# Apache Iceberg Kafka Connect sink 1.9.2 (Confluent Hub zip, Apache 2.0); the zip nests lib/ and manifest.json.
ADD --checksum=sha256:85f87006000b201d3266166b82ef7bf569f2819d0b1387679db6531dc7394916 https://hub-downloads.confluent.io/api/plugins/iceberg/iceberg-kafka-connect/versions/1.9.2/iceberg-iceberg-kafka-connect-1.9.2.zip /tmp/iceberg.zip
RUN mkdir -p /opt/kafka/plugins/iceberg-sink && cd /tmp && unzip -q iceberg.zip && rm -rf __MACOSX \
    && mv iceberg-iceberg-kafka-connect-1.9.2/lib /opt/kafka/plugins/iceberg-sink/lib \
    && mv iceberg-iceberg-kafka-connect-1.9.2/manifest.json /opt/kafka/plugins/iceberg-sink/ \
    && rm -rf /tmp/iceberg.zip /tmp/iceberg-iceberg-kafka-connect-1.9.2
# A custom converter lives in the plugin directory of the connector that loads it (Debezium docs).
COPY --from=converter --chmod=644 /src/target/tohaku-cdc-converters-1.0.0.jar /opt/kafka/plugins/debezium-postgres/
COPY infra/services/kafka-connect/worker.properties /etc/kafka/worker.properties
COPY infra/services/kafka-connect/jmx.yml /opt/jmx/config.yml
USER appuser
ENTRYPOINT ["/opt/kafka/bin/connect-distributed.sh", "/etc/kafka/worker.properties"]
