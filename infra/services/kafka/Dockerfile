# Single-node KRaft broker with the Prometheus JMX agent and the topic bootstrap script.
FROM alpine:3.20 AS fetch
RUN apk add --no-cache curl
# jmx_prometheus_javaagent 1.4.0 is not on Maven Central (it stops at 1.0.1); the official
# GitHub release of the same version is used and verified by checksum.
ARG JMX_AGENT_VERSION=1.4.0
ARG JMX_AGENT_SHA256=db1492e95a7ee95cd5e0a969875c0d4f0ef6413148d750351a41cc71d775f59a
RUN curl -fsSL -o /jmx_prometheus_javaagent.jar \
      "https://github.com/prometheus/jmx_exporter/releases/download/${JMX_AGENT_VERSION}/jmx_prometheus_javaagent-${JMX_AGENT_VERSION}.jar" \
 && echo "${JMX_AGENT_SHA256}  /jmx_prometheus_javaagent.jar" | sha256sum -c -

FROM apache/kafka:4.1.1
USER root
COPY --from=fetch /jmx_prometheus_javaagent.jar /opt/jmx/jmx_prometheus_javaagent.jar
COPY infra/services/kafka/jmx.yml /opt/jmx/jmx.yml
COPY infra/services/kafka/init-topics.sh /opt/init/init-topics.sh
# The data directory is created and owned by appuser so a fresh named volume inherits it.
RUN mkdir -p /var/lib/kafka/data \
 && chown -R appuser:appuser /var/lib/kafka \
 && chmod 0644 /opt/jmx/jmx_prometheus_javaagent.jar /opt/jmx/jmx.yml \
 && chmod 0755 /opt/init/init-topics.sh
USER appuser
