CREATE TABLE sensor_readings
(
    sensorid      STRING,
    reading       BIGINT,
    event_time    TIMESTAMP_LTZ(3) METADATA FROM 'timestamp',
    WATERMARK FOR event_time AS event_time
)
WITH (
    'connector' = 'kafka',
    'topic' = 'sensors',
    'properties.bootstrap.servers' = 'my-kafka-cluster-kafka-bootstrap.event-automation.svc:9095',
    'properties.sasl.jaas.config' = 'org.apache.kafka.common.security.scram.ScramLoginModule required username="<username_redacted>" password="<password_redacted>";',
    'properties.sasl.mechanism' = 'SCRAM-SHA-512',
    'properties.security.protocol' = 'SASL_SSL',
    'scan.startup.mode' = 'earliest-offset',
    'format' = 'json'
);



CREATE TABLE sensors_debounced
(
    sensorid      STRING,
    reading       BIGINT,
    event_time    TIMESTAMP_LTZ(3) METADATA FROM 'timestamp'
)
WITH (
    'connector' = 'kafka',
    'topic' = 'sensors-debounced',
    'properties.bootstrap.servers' = 'my-kafka-cluster-kafka-bootstrap.event-automation.svc:9095',
    'properties.sasl.jaas.config' = 'org.apache.kafka.common.security.scram.ScramLoginModule required username="<username_redacted>" password="<password_redacted>";',
    'properties.sasl.mechanism' = 'SCRAM-SHA-512',
    'properties.security.protocol' = 'SASL_SSL',
    'format' = 'json'
);


CREATE FUNCTION DEBOUNCE
    AS 'com.ibm.eventautomation.eventprocessing.udfdemos.ptf.Debounce'
    USING JAR '/opt/ibm/sp-backend/udfs/udfs.jar';


INSERT INTO
    sensors_debounced
SELECT
    sensorid,
    reading,
    event_time
FROM
    DEBOUNCE (
        input => TABLE sensor_readings
        PARTITION BY sensorid,
        on_time => DESCRIPTOR(event_time)
    );
