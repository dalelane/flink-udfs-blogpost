#!/bin/sh

# the URL from Step 1
URL=https://my-kafka-cluster-ibm-es-recapi-external-event-automation.apps.dalelane.cp.fyre.ibm.com

# the credentials from Step 2
USERNAME=<username_redacted>
PASSWORD=<password_redacted>

# the topic to produce messages to
TOPIC=bookings

# Construct JSON payload
BOOKING_ID=$(uuidgen)

# Generate random hours offset
# Tomorrow (24h) to 3 months from now (90 days = 2160 hours)
# Range: 24 to 2160 hours
START_HOURS_OFFSET=$((RANDOM % 2137 + 24))

# Duration: 6 hours to 14 days (336 hours)
# Range: 6 to 336 hours (331 possible values)
DURATION_HOURS=$((RANDOM % 331 + 6))

# Calculate timestamps (on the hour)
if [[ "$OSTYPE" == "darwin"* ]]; then
    # macOS
    BOOKING_START=$(date -u -v+${START_HOURS_OFFSET}H '+%Y-%m-%dT%H:00:00.000Z')
    BOOKING_END=$(date -u -v+$((START_HOURS_OFFSET + DURATION_HOURS))H '+%Y-%m-%dT%H:00:00.000Z')
else
    # Linux
    BOOKING_START=$(date -u -d "+${START_HOURS_OFFSET} hours" '+%Y-%m-%dT%H:00:00.000Z')
    BOOKING_END=$(date -u -d "+$((START_HOURS_OFFSET + DURATION_HOURS)) hours" '+%Y-%m-%dT%H:00:00.000Z')
fi

JSON_PAYLOAD="{\"bookingid\":\"$BOOKING_ID\",\"bookingstart\":\"$BOOKING_START\",\"bookingend\":\"$BOOKING_END\"}"

curl \
    --silent \
    -X POST \
    -H "Content-Type: text/plain" \
    -k \
    --data "$JSON_PAYLOAD" \
    -u $USERNAME:$PASSWORD \
    "$URL/topics/$TOPIC/records" > /dev/null
