#!/usr/bin/env bash
set -euo pipefail

SERVER="http://ticdc:8300"
PD="http://pd:2379"
TOPIC="tidb_cdc_orders"
SINK_URI="kafka://kafka:9092/${TOPIC}?protocol=canal-json&kafka-version=3.6.0&partition-num=1&replication-factor=1"

echo "Waiting for TiCDC API..."
for i in {1..60}; do
  if curl -sf "${SERVER}/api/v2/captures" >/dev/null; then break; fi
  sleep 2
done

# Ensure topic exists (Kafka auto-create is enabled, so this is not strictly necessary)

# Create changefeed that captures everything in appdb.*
# You can scope it further with a filter config file if needed.

echo "Creating changefeed to Kafka topic ${TOPIC} ..."
/cdc cli changefeed create \
  --server="${SERVER}" \
  --changefeed-id="appdb-to-kafka" \
  --sink-uri="${SINK_URI}" \
  --config - <<'EOF'
case-sensitive = true

[filter]
# replicate only our database
rules = ["appdb.*"]

[mounter]
worker-num = 8

[sink]
# canal-json is easy to eyeball while developing
protocol = "canal-json"
EOF

echo "Changefeed created. Listing changefeeds:"
/cdc cli changefeed list --server="${SERVER}" || true
