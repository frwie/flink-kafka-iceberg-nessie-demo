#!/bin/bash
set -e

BOOTSTRAP="${KAFKA_BOOTSTRAP:-localhost:9092}"
TIMEOUT="${KAFKA_WAIT_TIMEOUT:-60}"

echo "🎯 Waiting for Kafka to be ready at $BOOTSTRAP ..."

SECONDS=0
until /opt/bitnami/kafka/bin/kafka-metadata-quorum.sh \
    --bootstrap-server "$BOOTSTRAP" \
    describe --status >/dev/null 2>&1; do

    if [ $SECONDS -ge $TIMEOUT ]; then
        echo "❌ ERROR: Kafka did not become ready within ${TIMEOUT}s."
        exit 1
    fi

    echo "⏳ Kafka not ready yet... ($SECONDS sec)"
    sleep 2
done

echo "✅ Kafka is UP (after $SECONDS sec)"
echo

###############################################################################
# Create topics from env var
# Format: "topic1:partitions:replication,topic2:partitions:replication"
###############################################################################

if [ -n "${KAFKA_CREATE_TOPICS:-}" ]; then
    echo "📌 Creating Kafka topics:"
    echo "   $KAFKA_CREATE_TOPICS"
    echo

    IFS=',' read -ra TOPICS <<< "$KAFKA_CREATE_TOPICS"

    for T in "${TOPICS[@]}"; do
        IFS=':' read -ra CFG <<< "$T"
        NAME="${CFG[0]}"
        PART="${CFG[1]:-1}"
        REPL="${CFG[2]:-1}"

        echo "➡️  Creating topic: $NAME (partitions=$PART, replication=$REPL)"

        /opt/bitnami/kafka/bin/kafka-topics.sh \
            --create \
            --if-not-exists \
            --topic "$NAME" \
            --bootstrap-server "$BOOTSTRAP" \
            --partitions "$PART" \
            --replication-factor "$REPL" || true

    done
else
    echo "ℹ️ No topics defined in KAFKA_CREATE_TOPICS"
fi

echo
echo "🏁 Topic creation complete!"
