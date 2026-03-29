CREATE TABLE sensor_readings
(
    sensortime          STRING,
    sensorid            STRING,
    temperature         DOUBLE,
    humidity            BIGINT,
    event_time          TIMESTAMP_LTZ(3) METADATA FROM 'timestamp',
    WATERMARK FOR event_time AS event_time - INTERVAL '0.05' SECOND
)
WITH (
    'connector' = 'kafka',
    'topic' = 'SENSOR.READINGS',
    'properties.bootstrap.servers' = 'my-kafka-cluster-kafka-bootstrap.event-automation.svc:9095',
    'properties.sasl.jaas.config' = 'org.apache.kafka.common.security.scram.ScramLoginModule required username="<username_redacted>" password="<password_redacted>";',
    'properties.sasl.mechanism' = 'SCRAM-SHA-512',
    'properties.security.protocol' = 'SASL_SSL',
    'format' = 'json',
    'scan.startup.mode' = 'earliest-offset'
);

CREATE TEMPORARY VIEW glitchy_sensor AS
    SELECT
        *
    FROM
        sensor_readings
    WHERE
        sensorid = 'DM-0-10';


CREATE FUNCTION L1_MEDOID
    AS 'com.ibm.eventautomation.eventprocessing.udfdemos.aggregate.L1Medoid'
    USING JAR '/opt/ibm/sp-backend/udfs/udfs.jar';

CREATE TEMPORARY VIEW average AS
    SELECT
        window_start, window_end,
        AVG(temperature)       AS average temp,
        L1_MEDOID(temperature) AS l1medoid temp,
        AVG(humidity)          AS average humidity,
        L1_MEDOID(humidity)    AS l1medoid humidity
    FROM
        TABLE (
            TUMBLE (
                TABLE glitchy_sensor,
                DESCRIPTOR(event_time),
                INTERVAL '1' HOUR
            )
        )
    GROUP BY
        window_start, window_end, window_time;

