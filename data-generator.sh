#!/usr/bin/env bash
set -euo pipefail

# -------------------------------------------
# Help / Usage
# -------------------------------------------
usage() {
  cat <<EOF
Usage: $(basename "$0") [NUM_PRODUCERS] [NUM_MESSAGES] [KEY_PREFIX] [UPPER_LIMIT_VALUE] [NUMBER_DIFFERENT_KEYS]

Starts multiple parallel Kafka producers using docker-exec and sends random messages
(e.g. user012,12345). Keys are zero-padded automatically.

Arguments:
  NUM_PRODUCERS           Number of producers to run in parallel (default: 3)
  NUM_MESSAGES            Number of messages *per producer* (default: 1000)
  KEY_PREFIX              Prefix for keys (default: "user")
  UPPER_LIMIT_VALUE       Max random value (default: 15000)
  NUMBER_DIFFERENT_KEYS   Number of different keys (default: 10)

Environment variables:
  BROKER          Kafka broker address   (default: kafka:9092)
  TOPIC           Kafka topic name       (default: transactions)
  CONTAINER       Kafka Docker container (default: kafka)

Examples:
  $(basename "$0")
  $(basename "$0") 5 2000 user 20000 100
  BROKER=localhost:9092 ./$(basename "$0") 10 1000

EOF
  exit 0
}

if [[ "${1:-}" == "-h" || "${1:-}" == "--help" ]]; then
  usage
fi

# -------------------------------------------
# Parameters
# -------------------------------------------
SECONDS=0

NUM_PRODUCERS=${1:-3}
NUM_MESSAGES=${2:-1000}
KEY_PREFIX=${3:-"user"}
UPPER_LIMIT_VALUE=${4:-15000}
NUMBER_DIFFERENT_KEYS=${5:-10}

# Determine digits required for zero-padding
DIGITS=${#NUMBER_DIFFERENT_KEYS}

BROKER=${BROKER:-kafka:9092}
TOPIC=${TOPIC:-transactions}
CONTAINER=${CONTAINER:-kafka}

TOTAL_EXPECTED=$(( NUM_PRODUCERS * NUM_MESSAGES ))

echo "🚀 Starting $NUM_PRODUCERS producers, each sending $NUM_MESSAGES messages"
echo "🔑 Key prefix           : $KEY_PREFIX"
echo "🔢 Number of keys       : $NUMBER_DIFFERENT_KEYS"
echo "🔼 Max value            : $UPPER_LIMIT_VALUE"
echo "💥 Total messages       : $TOTAL_EXPECTED"

# -------------------------------------------
# Validate Kafka container
# -------------------------------------------
if ! docker ps --format "{{.Names}}" | grep -q "^${CONTAINER}$"; then
  echo "❌ Error: Kafka container '$CONTAINER' is not running."
  exit 1
fi

# -------------------------------------------
# Random message generator
# -------------------------------------------
generate_messages() {
  local count=$1
  for ((i=1; i<=count; i++)); do
    num=$((RANDOM % NUMBER_DIFFERENT_KEYS))
    key="$(printf "%s%0${DIGITS}d" "$KEY_PREFIX" "$num")"
    value=$((RANDOM % UPPER_LIMIT_VALUE))
    echo "$key,$value"
  done
}

# -------------------------------------------
# Start producers in parallel
# -------------------------------------------
for ((p=1; p<=NUM_PRODUCERS; p++)); do
  (
    start_time=$(date +%s)
    echo "🚀 Producer $p starting (sending $NUM_MESSAGES messages)"

    generate_messages "$NUM_MESSAGES" | \
      docker exec -i "$CONTAINER" kafka-console-producer.sh \
        --broker-list "$BROKER" \
        --topic "$TOPIC"

    finish_time=$(date +%s)
    echo "✅ Producer $p finished in $(( finish_time - start_time )) seconds"
  ) &
done

wait

# -------------------------------------------
# Summary
# -------------------------------------------
TOTAL_ELAPSED=$SECONDS
echo "🎉 All $NUM_PRODUCERS producers finished in $TOTAL_ELAPSED seconds"
echo "📦 Total messages sent: $TOTAL_EXPECTED"
