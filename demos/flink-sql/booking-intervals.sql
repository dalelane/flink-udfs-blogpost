CREATE TABLE booking_requests___TABLE
(
    bookingid           STRING,
    bookingstart        STRING,
    bookingend          STRING,
    event_time          TIMESTAMP_LTZ(3) METADATA FROM 'timestamp',
    WATERMARK FOR event_time AS event_time - INTERVAL '0.05' SECOND
)
WITH (
    'connector' = 'kafka',
    'topic' = 'bookings',
    'properties.bootstrap.servers' = 'my-kafka-cluster-kafka-bootstrap.event-automation.svc:9095',
    'properties.sasl.jaas.config' = 'org.apache.kafka.common.security.scram.ScramLoginModule required username="<username_redacted>" password="<password_redacted>";',
    'properties.sasl.mechanism' = 'SCRAM-SHA-512',
    'properties.security.protocol' = 'SASL_SSL',
    'format' = 'json',
    'scan.startup.mode' = 'earliest-offset'
);

CREATE TEMPORARY VIEW booking_requests AS
    SELECT
        bookingid,
        TO_TIMESTAMP_LTZ(bookingstart) AS bookingstart,
        TO_TIMESTAMP_LTZ(bookingend)   AS bookingend,
        event_time
    FROM
        booking_requests___TABLE;


CREATE FUNCTION DAILY_INTERVALS
    AS 'com.ibm.eventautomation.eventprocessing.udfdemos.table.DailyIntervals'
    USING JAR '/opt/ibm/sp-backend/udfs/udfs.jar';

CREATE TEMPORARY VIEW daily_bookings AS
    SELECT
        bookingid,
		bookingstart, bookingend,
        start_time, end_time
    FROM
        booking_requests
    CROSS JOIN
        LATERAL TABLE ( DAILY_INTERVALS(bookingstart, bookingend) );
