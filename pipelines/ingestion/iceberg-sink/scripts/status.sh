#!/usr/bin/env bash
# Print connector/task state and the consumer lag of group connect-<name>.
#   status.sh <connector-name>
# CONNECT_URL (env) defaults to the host port; lag is read inside the kafka container.
set -euo pipefail

name=${1:?usage: status.sh <connector-name>}
connect_url=${CONNECT_URL:-http://127.0.0.1:18083}

curl -sS "$connect_url/connectors/$name/status" | python3 -c '
import json, sys
status = json.load(sys.stdin)
print("connector:", status["connector"]["state"])
for task in status.get("tasks", []):
    print("task %s: %s" % (task["id"], task["state"]))
    if task.get("trace"):
        print(task["trace"].splitlines()[0])
'
echo "consumer lag (group connect-$name):"
# KAFKA_OPTS= disables the JMX agent that the container sets, which would clash on its port.
docker compose exec -T -e KAFKA_OPTS= kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server kafka:9092 --describe --group "connect-$name" 2>&1 | grep -v '^WARN' || true
