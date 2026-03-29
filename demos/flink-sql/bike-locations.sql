CREATE TABLE bike_updates___TABLE
(
    journeyid             STRING,
    bikeid                STRING,
    usertype              STRING,
    location              ROW<latitude DOUBLE, longitude DOUBLE>,
    battery               BIGINT,
    `time`                STRING,
    time___EVENT_TIME     AS TO_TIMESTAMP_LTZ(`time`),
    WATERMARK FOR time___EVENT_TIME AS time___EVENT_TIME - INTERVAL '0.05' SECOND
)
WITH (
    'connector' = 'kafka',
    'topic' = 'BIKESHARING.LOCATION',
    'properties.bootstrap.servers' = 'my-kafka-cluster-kafka-bootstrap.event-automation.svc:9095',
    'properties.sasl.jaas.config' = 'org.apache.kafka.common.security.scram.ScramLoginModule required username="<username_redacted>" password="<password_redacted>";',
    'properties.sasl.mechanism' = 'SCRAM-SHA-512',
    'properties.security.protocol' = 'SASL_SSL',
    'format' = 'json',
    'scan.startup.mode' = 'earliest-offset'
);

CREATE TEMPORARY VIEW bike_updates AS
    SELECT
        journeyid                    AS journeyid,
        bikeid                       AS bikeid,
        usertype                     AS usertype,
        location                     AS location,
        battery                      AS battery,
        time___EVENT_TIME            AS `time`
    FROM
        bike_updates___TABLE;


CREATE TEMPORARY VIEW bike_locations AS
    SELECT
        `time`,
        journeyid, bikeid,
        LAG(location, 1) OVER (PARTITION BY bikeid ORDER BY `time`) AS `last location`,
        location
    FROM
        bike_updates;


CREATE FUNCTION GEOSPATIAL_DISTANCE
    AS 'com.ibm.eventautomation.eventprocessing.udfdemos.scalar.GeospatialDistance'
    USING JAR '/opt/ibm/sp-backend/udfs/udfs.jar';

CREATE TEMPORARY VIEW distance_travelled AS
    SELECT
        bikeid, `last location`, location,
        GEOSPATIAL_DISTANCE(`last location`.latitude, `last location`.longitude,
                            location.latitude, location.longitude) AS dist
    FROM
        bike_locations;
