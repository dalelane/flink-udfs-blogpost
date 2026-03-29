CREATE TABLE transactions
(
    accountnum          STRING,
    accounttype         STRING,
    event_time          TIMESTAMP_LTZ(3) METADATA FROM 'timestamp',
    WATERMARK FOR event_time AS event_time - INTERVAL '0.05' SECOND
)
WITH (
    'connector' = 'kafka',
    'topic' = 'credit-cards',
    'properties.bootstrap.servers' = 'my-kafka-cluster-kafka-bootstrap.event-automation.svc:9095',
    'properties.sasl.jaas.config' = 'org.apache.kafka.common.security.scram.ScramLoginModule required username="<username_redacted>" password="<password_redacted>";',
    'properties.sasl.mechanism' = 'SCRAM-SHA-512',
    'properties.security.protocol' = 'SASL_SSL',
    'format' = 'json',
    'scan.startup.mode' = 'earliest-offset'
);


CREATE FUNCTION CREDIT_CARD_CHECKSUM
    AS 'com.ibm.eventautomation.eventprocessing.udfdemos.scalar.CreditCardChecksum'
    USING JAR '/opt/ibm/sp-backend/udfs/udfs.jar';

CREATE TEMPORARY VIEW checksum AS
    SELECT
        accountnum, accounttype,
        CREDIT_CARD_CHECKSUM(accountnum) AS is_valid,
        event_time
    FROM
        transactions;
