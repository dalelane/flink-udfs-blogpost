Notes to remind me how I setup demonstrations of each of these UDFs

---

## L1_MEDOID

Demonstrating `com.ibm.eventautomation.eventprocessing.udfdemos.aggregate.L1Medoid`

I used the [`kafka-connect-loosehangerjeans-source`](https://github.com/IBM/kafka-connect-loosehangerjeans-source) connector (set up by the [event-automation-demo](https://github.com/ibm/event-automation-demo) Ansible playbook).

The topic `SENSOR.READINGS` is a good fit for this demo.

I added this config override to the `kafka-datagen` KafkaConnector to get one of the simulated sensors to periodically "glitch" and emit outlier readings:

```yaml
spec:
  config:
    # proportion of events from the sensor to "glitch"
    highsensorreadings.outlier.ratio: 0.2
    # increase frequency of sensor readings to demo more quickly
    timings.ms.sensorreadings: 20000
```

The ID of the sensor that periodically that periodically glitches will be written to the log of the Connect pod:

```
HighSensorReadingGenerator:92 - high readings to be reported for DM-0-10
```


---

## DEBOUNCE

`com.ibm.eventautomation.eventprocessing.udfdemos.ptf.Debounce`

I created a topic called `sensors`.

I used the [`debounce-send.sh`](./debounce-send.sh) script to send randomly generated sensor readings.

The script is just using `curl` to make an HTTP POST to the Event Streams REST producer API. (This could be adapted to `kafka-console-producer.sh` if preferred).

The URL and credentials in [the script](./debounce-send.sh) need updating if used on another cluster.


---

## SESSION_ENRICHER

`com.ibm.eventautomation.eventprocessing.udfdemos.ptf.SessionEnricher`

I used the [`kafka-connect-loosehangerjeans-source`](https://github.com/IBM/kafka-connect-loosehangerjeans-source) connector (set up by the [event-automation-demo](https://github.com/ibm/event-automation-demo) Ansible playbook).

The topic `CLICKTRACKING` is a good fit for this demo.


---

## CREDIT_CARD_CHECKSUM

`com.ibm.eventautomation.eventprocessing.udfdemos.scalar.CreditCardChecksum`

I created a topic called `credit-cards`.

I used the [`creditcard-send.sh`](./creditcard-send.sh) script to send a randomly selected credit card number from [a small CSV file](./creditcard-data.csv).

The script is just using `curl` to make an HTTP POST to the Event Streams REST producer API. (This could be adapted to `kafka-console-producer.sh` if preferred).

The URL and credentials in [the script](./creditcard-send.sh) need updating if used on another cluster.


---

## GEOSPATIAL_DISTANCE

`com.ibm.eventautomation.eventprocessing.udfdemos.scalar.GeospatialDistance`

I used the [`kafka-connect-bikesharing-source`](https://github.com/dalelane/kafka-connect-bikesharing-source) connector (set up using the [example specs](https://github.com/dalelane/kafka-connect-bikesharing-source/tree/master/deploy)).

The topic `BIKESHARING.LOCATION` is a good fit for this demo.


---

## DAILY_INTERVALS

`com.ibm.eventautomation.eventprocessing.udfdemos.table.DailyIntervals`

I created a topic called `bookings`.

I used the [`dailyinterval-send.sh`](./dailyinterval-send.sh) script to send an event with a randomly generated start and finish timestamp.

The script is just using `curl` to make an HTTP POST to the Event Streams REST producer API. (This could be adapted to `kafka-console-producer.sh` if preferred).

The URL and credentials in [the script](./dailyinterval-send.sh) need updating if used on another cluster.



---
