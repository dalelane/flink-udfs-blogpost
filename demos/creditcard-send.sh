#!/bin/sh

# allow this script to be run from other locations, despite the
#  relative file paths used in it
if [[ $BASH_SOURCE = */* ]]; then
    cd -- "${BASH_SOURCE%/*}/" || exit
fi

# the URL for an Event Streams REST producer
URL=https://my-kafka-cluster-ibm-es-recapi-external-event-automation.apps.dalelane.cp.fyre.ibm.com

# credentials for Event Streams
USERNAME=<username_redacted>
PASSWORD=<password_redacted>

# the topic to produce messages to
TOPIC=credit-cards

# select a random line from the CSV file
RANDOM_LINE=$(shuf -n 1 creditcard-data.csv)

# parse the CSV line (format: accountnum,accounttype)
ACCOUNTNUM=$(echo "$RANDOM_LINE" | cut -d',' -f1)
ACCOUNTTYPE=$(echo "$RANDOM_LINE" | cut -d',' -f2)

# construct JSON payload
JSON_PAYLOAD=$(cat <<EOF
{
    "accountnum": "$ACCOUNTNUM",
    "accounttype": "$ACCOUNTTYPE"
}
EOF
)

curl \
    --silent \
    -X POST \
    -H "Content-Type: text/plain" \
    -k \
    --data "$JSON_PAYLOAD" \
    -u $USERNAME:$PASSWORD \
    "$URL/topics/$TOPIC/records" > /dev/null
