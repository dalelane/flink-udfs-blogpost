#!/bin/sh

# the URL for an Event Streams REST producer
URL=https://my-kafka-cluster-ibm-es-recapi-external-event-automation.apps.dalelane.cp.fyre.ibm.com

# credentials for Event Streams
USERNAME=<username_redacted>
PASSWORD=<password_redacted>

# the topic to produce messages to
TOPIC=sensors

# Generate 4 sensor IDs
SENSOR_IDS=()
for i in $(seq 1 4); do
    SENSOR_NUM=$(printf "%03d" $((RANDOM % 1000)))
    SENSOR_IDS+=("sensor-$SENSOR_NUM")
done

# Generate events for each sensor with random counts and readings
ALL_EVENTS=()

for SENSOR_ID in "${SENSOR_IDS[@]}"; do
    # Random number of events between 10 and 30 for this sensor
    NUM_EVENTS=$((RANDOM % 21 + 10))

    # Base reading for this sensor (between 50 and 150)
    BASE_READING=$((RANDOM % 101 + 50))

    # Generate events for this sensor
    for j in $(seq 1 $NUM_EVENTS); do
        # Vary the reading slightly from the base (±10)
        VARIATION=$((RANDOM % 21 - 10))
        READING=$((BASE_READING + VARIATION))

        # Store the event as "sensorid:reading"
        ALL_EVENTS+=("$SENSOR_ID:$READING")
    done
done

# Shuffle all events to interleave them
if [[ "$OSTYPE" == "darwin"* ]]; then
    # macOS - use jot and sort for shuffling
    SHUFFLED_EVENTS=($(printf '%s\n' "${ALL_EVENTS[@]}" | while read line; do echo "$RANDOM:$line"; done | sort -n | cut -d: -f2-))
else
    # Linux - use shuf
    SHUFFLED_EVENTS=($(printf '%s\n' "${ALL_EVENTS[@]}" | shuf))
fi

# Send each event with a random delay
for EVENT in "${SHUFFLED_EVENTS[@]}"; do
    # Parse the event
    SENSOR_ID=$(echo "$EVENT" | cut -d':' -f1)
    READING=$(echo "$EVENT" | cut -d':' -f2)

    # Construct JSON payload
    JSON_PAYLOAD=$(cat <<EOF
{
    "sensorid": "$SENSOR_ID",
    "reading": $READING
}
EOF
)

# Send the event
echo "Sending: $JSON_PAYLOAD"
    curl \
        --silent \
        -X POST \
        -H "Content-Type: text/plain" \
        -k \
        --data "$JSON_PAYLOAD" \
        -u $USERNAME:$PASSWORD \
        "$URL/topics/$TOPIC/records" > /dev/null

    sleep 1
done

echo "All events sent!"
