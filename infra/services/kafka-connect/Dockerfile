# Kafka Connect distributed worker with the Debezium PostgreSQL plugin and the JMX agent.
FROM alpine:3.20 AS fetch
RUN apk add --no-cache curl
ARG DEBEZIUM_VERSION=3.3.2.Final
ARG DEBEZIUM_SHA256=3664f6b2cb8e3f09ffad2f4e4d97749a3d4d5820efc83141c1e27956d1a0fcdd
RUN curl -fsSL -o /plugin.tar.gz \
      "https://repo1.maven.org/maven2/io/debezium/debezium-connector-postgres/${DEBEZIUM_VERSION}/debezium-connector-postgres-${DEBEZIUM_VERSION}-plugin.tar.gz" \
 && echo "${DEBEZIUM_SHA256}  /plugin.tar.gz" | sha256sum -c - \
 && mkdir /plugin && tar xzf /plugin.tar.gz -C /plugin --strip-components=1
# See infra/services/kafka/Dockerfile: 1.4.0 is only published as a GitHub release asset.
ARG JMX_AGENT_VERSION=1.4.0
ARG JMX_AGENT_SHA256=db1492e95a7ee95cd5e0a969875c0d4f0ef6413148d750351a41cc71d775f59a
RUN curl -fsSL -o /jmx_prometheus_javaagent.jar \
      "https://github.com/prometheus/jmx_exporter/releases/download/${JMX_AGENT_VERSION}/jmx_prometheus_javaagent-${JMX_AGENT_VERSION}.jar" \
 && echo "${JMX_AGENT_SHA256}  /jmx_prometheus_javaagent.jar" | sha256sum -c -

FROM apache/kafka:4.1.1
USER root
COPY --from=fetch /plugin /opt/kafka/plugins/debezium-postgres
COPY --from=fetch /jmx_prometheus_javaagent.jar /opt/jmx/jmx_prometheus_javaagent.jar
COPY infra/services/kafka-connect/jmx.yml /opt/jmx/jmx.yml
COPY infra/services/kafka-connect/worker.properties /etc/kafka/worker.properties
RUN chmod -R a+rX /opt/kafka/plugins /opt/jmx /etc/kafka/worker.properties
USER appuser
# The base image's CMD would otherwise be passed to connect-distributed.sh as an argument.
ENTRYPOINT ["/opt/kafka/bin/connect-distributed.sh", "/etc/kafka/worker.properties"]
CMD []
