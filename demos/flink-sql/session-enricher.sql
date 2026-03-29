CREATE TABLE clicks
(
    sessionid         STRING,
    eventid           STRING,
    type              STRING,
    context           ROW<device ROW<type STRING, os STRING, resolution STRING>, browser ROW<name STRING, version STRING, useragent STRING, enabled ROW<cookies BOOLEAN, javascript BOOLEAN>>, ipaddress STRING, donottrack BOOLEAN>,
    referrer          STRING,
    customer          ROW<id STRING, name STRING, emails ARRAY<STRING>>,
    url               STRING,
    product           STRING,
    `timestamp`       STRING,
    event_time        TIMESTAMP_LTZ(3) METADATA FROM 'timestamp',
    WATERMARK FOR event_time AS event_time - INTERVAL '0.05' SECOND
)
WITH (
    'connector' = 'kafka',
    'topic' = 'CLICKTRACKING',
    'properties.bootstrap.servers' = 'my-kafka-cluster-kafka-bootstrap.event-automation.svc:9095',
    'properties.sasl.jaas.config' = 'org.apache.kafka.common.security.scram.ScramLoginModule required username="<username_redacted>" password="<password_redacted>";',
    'properties.sasl.mechanism' = 'SCRAM-SHA-512',
    'properties.security.protocol' = 'SASL_SSL',
    'format' = 'json',
    'scan.startup.mode' = 'latest-offset'
);


CREATE TABLE clicks_enriched
(
    -- original properties
    sessionid               STRING,
    eventid                 STRING,
    type                    STRING,
    context                 ROW<device ROW<type STRING, os STRING, resolution STRING>, browser ROW<name STRING, version STRING, useragent STRING, enabled ROW<cookies BOOLEAN, javascript BOOLEAN>>, ipaddress STRING, donottrack BOOLEAN>,
    referrer                STRING,
    customer                ROW<id STRING, name STRING, emails ARRAY<STRING>>,
    url                     STRING,
    product                 STRING,
    `timestamp`             STRING,
    -- enriched/output properties
    session_duration_so_far BIGINT,
    event_count_in_session  INT,
    event_type_counts       MAP<STRING, INT>
)
WITH (
    'connector' = 'kafka',
    'topic' = 'CLICKTRACKING.ENRICHED',
    'properties.bootstrap.servers' = 'my-kafka-cluster-kafka-bootstrap.event-automation.svc:9095',
    'properties.sasl.jaas.config' = 'org.apache.kafka.common.security.scram.ScramLoginModule required username="<username_redacted>" password="<password_redacted>";',
    'properties.sasl.mechanism' = 'SCRAM-SHA-512',
    'properties.security.protocol' = 'SASL_SSL',
    'format' = 'json'
);



CREATE FUNCTION SESSION_ENRICHER
    AS 'com.ibm.eventautomation.eventprocessing.udfdemos.ptf.SessionEnricher'
    USING JAR '/opt/ibm/sp-backend/udfs/udfs.jar';

INSERT INTO clicks_enriched
    SELECT
        sessionid,
        eventid,
        type,
        context,
        referrer,
        customer,
        url,
        product,
        `timestamp`,
        session_duration_so_far,
        event_count_in_session,
        event_type_counts
    FROM
        SESSION_ENRICHER (
            input => TABLE clicks PARTITION BY sessionid,
            on_time => DESCRIPTOR(event_time),
            event_type_field => 'type'
        );
