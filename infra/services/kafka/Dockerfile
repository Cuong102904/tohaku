FROM apache/kafka:4.1.1@sha256:0bc1bb2478f45b6cea78864df86acdc11e8df2c5172477819a4d12942cbe5d40
USER root
ADD --checksum=sha256:db1492e95a7ee95cd5e0a969875c0d4f0ef6413148d750351a41cc71d775f59a https://github.com/prometheus/jmx_exporter/releases/download/1.4.0/jmx_prometheus_javaagent-1.4.0.jar /opt/jmx/agent.jar
RUN chmod 644 /opt/jmx/agent.jar
COPY infra/services/kafka/jmx.yml /opt/jmx/config.yml
COPY infra/services/kafka/init-topics.sh /opt/kafka/init-topics.sh
USER appuser
