FROM apache/kafka:4.1.1@sha256:0bc1bb2478f45b6cea78864df86acdc11e8df2c5172477819a4d12942cbe5d40
USER root
ADD --checksum=sha256:db1492e95a7ee95cd5e0a969875c0d4f0ef6413148d750351a41cc71d775f59a https://github.com/prometheus/jmx_exporter/releases/download/1.4.0/jmx_prometheus_javaagent-1.4.0.jar /opt/jmx/agent.jar
ADD --checksum=sha256:3664f6b2cb8e3f09ffad2f4e4d97749a3d4d5820efc83141c1e27956d1a0fcdd https://repo.maven.apache.org/maven2/io/debezium/debezium-connector-postgres/3.3.2.Final/debezium-connector-postgres-3.3.2.Final-plugin.tar.gz /tmp/plugin.tar.gz
ADD --checksum=sha256:1c28bb0fc4e737f56bba389a936535565607d89502458d5f28bbe4c02ac4bb3a https://repo.maven.apache.org/maven2/io/apicurio/apicurio-registry-distro-connect-converter/3.3.3/apicurio-registry-distro-connect-converter-3.3.3.tar.gz /tmp/apicurio.tar.gz
RUN mkdir -p /opt/kafka/plugins/apicurio-converter && tar -xzf /tmp/apicurio.tar.gz -C /opt/kafka/plugins/apicurio-converter && rm /tmp/apicurio.tar.gz
RUN mkdir -p /opt/kafka/plugins/debezium-postgres && tar -xzf /tmp/plugin.tar.gz -C /opt/kafka/plugins/debezium-postgres --strip-components=1 && rm /tmp/plugin.tar.gz && chmod 644 /opt/jmx/agent.jar
COPY infra/services/kafka-connect/worker.properties /etc/kafka/worker.properties
COPY infra/services/kafka-connect/jmx.yml /opt/jmx/config.yml
USER appuser
ENTRYPOINT ["/opt/kafka/bin/connect-distributed.sh", "/etc/kafka/worker.properties"]
