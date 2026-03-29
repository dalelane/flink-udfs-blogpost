/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 *  Unless required by applicable law or agreed to in writing, software
 *  distributed under the License is distributed on an "AS IS" BASIS,
 *  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *  See the License for the specific language governing permissions and
 *  limitations under the License.
 */
package com.ibm.eventautomation.eventprocessing.udfdemos.ptf;

import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.TableResult;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.types.Row;
import org.apache.flink.util.CloseableIterator;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.*;


class DebounceTest {

    private StreamTableEnvironment tableEnv;

    @BeforeEach
    void setUp() {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);
        tableEnv = StreamTableEnvironment.create(env, EnvironmentSettings.inStreamingMode());
        tableEnv.createTemporarySystemFunction("DEBOUNCE", Debounce.class);
    }


    List<Row> collectResults(TableResult result, int maxRows) throws Exception {
        List<Row> rows = new ArrayList<>();
        try (CloseableIterator<Row> iterator = result.collect()) {
            int count = 0;
            while (iterator.hasNext() && count < maxRows) {
                rows.add(iterator.next());
                count++;
            }
        }
        return rows;
    }


    @Test
    void testBasicDebounce() throws Exception {
        tableEnv.executeSql(
            "CREATE TABLE sensor_data (" +
                "sensorid STRING, " +
                "reading BIGINT, " +
                "event_time TIMESTAMP_LTZ(3), " +
                "WATERMARK FOR event_time AS event_time" +
            ") WITH (" +
                "'connector' = 'datagen', " +
                "'rows-per-second' = '1', " +
                "'number-of-rows' = '1', " +
                "'fields.sensorid.kind' = 'sequence', " +
                "'fields.sensorid.start' = '1', " +
                "'fields.sensorid.end' = '1'" +
            ")"
        );

        TableResult result = tableEnv.executeSql(
            "SELECT * FROM DEBOUNCE(" +
                "input => TABLE sensor_data PARTITION BY sensorid, " +
                "on_time => DESCRIPTOR(event_time)" +
            ")"
        );

        List<Row> rows = collectResults(result, 1);
        assertEquals(1, rows.size(), "Should emit exactly one debounced event");

        Row row = rows.get(0);
        assertEquals(5, row.getArity(), "Output should have 5 fields (partition key + 3 data fields + rowtime)");
        assertNotNull(row.getField(0), "Partition key should not be null");
        assertNotNull(row.getField(1), "sensorid should not be null");
        assertNotNull(row.getField(2), "reading should not be null");
        assertNotNull(row.getField(3), "event_time should not be null");
    }


    @Test
    void testMultiplePartitions() throws Exception {
        tableEnv.executeSql(
            "CREATE TABLE sensor_data (" +
                "sensorid STRING, " +
                "reading BIGINT, " +
                "event_time TIMESTAMP_LTZ(3), " +
                "WATERMARK FOR event_time AS event_time" +
            ") WITH (" +
                "'connector' = 'datagen', " +
                "'rows-per-second' = '10', " +
                "'number-of-rows' = '10', " +
                "'fields.sensorid.kind' = 'sequence', " +
                "'fields.sensorid.start' = '1', " +
                "'fields.sensorid.end' = '3'" +
            ")"
        );

        TableResult result = tableEnv.executeSql(
            "SELECT * FROM DEBOUNCE(" +
                "input => TABLE sensor_data PARTITION BY sensorid, " +
                "on_time => DESCRIPTOR(event_time)" +
            ")"
        );

        List<Row> rows = collectResults(result, 10);
        assertTrue(rows.size() > 0, "Should have debounced events");

        long distinctSensors = rows.stream()
            .map(row -> row.getField(0))
            .distinct()
            .count();
        assertTrue(distinctSensors > 1, "Should have events from multiple sensors");
        for (Row row : rows) {
            assertEquals(5, row.getArity(), "Output should have 5 fields (partition key + 3 data fields + rowtime)");
            assertNotNull(row.getField(0), "Partition key should not be null");
            assertNotNull(row.getField(1), "sensorid should not be null");
            assertNotNull(row.getField(2), "reading should not be null");
            assertNotNull(row.getField(3), "event_time should not be null");
        }
    }


    @Test
    void testOutputSchema() throws Exception {
        tableEnv.executeSql(
            "CREATE TABLE events (" +
                "sensorid STRING, " +
                "reading BIGINT, " +
                "event_time TIMESTAMP_LTZ(3), " +
                "WATERMARK FOR event_time AS event_time" +
            ") WITH (" +
                "'connector' = 'datagen', " +
                "'rows-per-second' = '1', " +
                "'number-of-rows' = '1', " +
                "'fields.sensorid.kind' = 'sequence', " +
                "'fields.sensorid.start' = '1', " +
                "'fields.sensorid.end' = '1'" +
            ")"
        );

        TableResult result = tableEnv.executeSql(
            "SELECT * FROM DEBOUNCE(" +
                "input => TABLE events PARTITION BY sensorid, " +
                "on_time => DESCRIPTOR(event_time)" +
            ")"
        );

        List<Row> rows = collectResults(result, 1);
        assertEquals(1, rows.size(), "Should have one event");

        Row row = rows.get(0);
        assertEquals(5, row.getArity(), "Output should have 5 fields (partition key + 3 data fields + rowtime)");
        assertNotNull(row.getField(0), "Partition key should not be null");
        assertNotNull(row.getField(1), "sensorid should not be null");
        assertTrue(row.getField(1) instanceof String, "sensorid should be String");
        assertNotNull(row.getField(2), "reading should not be null");
        assertTrue(row.getField(2) instanceof Long, "reading should be Long");
        assertNotNull(row.getField(3), "event_time should not be null");
    }


    @Test
    void testDebounceReducesEventCount() throws Exception {
        tableEnv.executeSql(
            "CREATE TABLE rapid_events (" +
                "sensorid STRING, " +
                "reading BIGINT, " +
                "event_time TIMESTAMP_LTZ(3), " +
                "WATERMARK FOR event_time AS event_time" +
            ") WITH (" +
                "'connector' = 'datagen', " +
                "'rows-per-second' = '100', " +
                "'number-of-rows' = '50', " +
                "'fields.sensorid.kind' = 'sequence', " +
                "'fields.sensorid.start' = '1', " +
                "'fields.sensorid.end' = '1'" +
            ")"
        );

        TableResult result = tableEnv.executeSql(
            "SELECT * FROM DEBOUNCE(" +
                "input => TABLE rapid_events PARTITION BY sensorid, " +
                "on_time => DESCRIPTOR(event_time)" +
            ")"
        );

        List<Row> rows = collectResults(result, 50);

        assertTrue(rows.size() < 50,
            "Debouncing should reduce event count from 50 to fewer events, got: " + rows.size());
        assertTrue(rows.size() >= 1,
            "Should have at least one debounced event");

        for (Row row : rows) {
            assertEquals("1", row.getField(0), "All events should be for sensor 1");
        }
    }


    @Test
    void testInterleavedPartitions() throws Exception {
        tableEnv.executeSql(
            "CREATE TABLE interleaved_events (" +
                "sensorid STRING, " +
                "reading BIGINT, " +
                "event_time TIMESTAMP_LTZ(3), " +
                "WATERMARK FOR event_time AS event_time" +
            ") WITH (" +
                "'connector' = 'datagen', " +
                "'rows-per-second' = '20', " +
                "'number-of-rows' = '20', " +
                "'fields.sensorid.kind' = 'sequence', " +
                "'fields.sensorid.start' = '1', " +
                "'fields.sensorid.end' = '2'" +
            ")"
        );

        TableResult result = tableEnv.executeSql(
            "SELECT * FROM DEBOUNCE(" +
                "input => TABLE interleaved_events PARTITION BY sensorid, " +
                "on_time => DESCRIPTOR(event_time)" +
            ")"
        );

        List<Row> rows = collectResults(result, 20);
        assertTrue(rows.size() > 0, "Should have debounced events");

        List<String> partition1Events = rows.stream()
            .filter(row -> "1".equals(row.getField(0)))
            .map(row -> row.getField(0).toString())
            .collect(Collectors.toList());
        List<String> partition2Events = rows.stream()
            .filter(row -> "2".equals(row.getField(0)))
            .map(row -> row.getField(0).toString())
            .collect(Collectors.toList());

        assertTrue(partition1Events.size() > 0, "Partition 1 should have events");
        assertTrue(partition2Events.size() > 0, "Partition 2 should have events");

        assertTrue(rows.size() < 20,
            "Debouncing should reduce total event count from 20, got: " + rows.size());
    }


    @Test
    void testEmptyInput() throws Exception {
        tableEnv.executeSql(
            "CREATE TABLE empty_events (" +
                "sensorid STRING, " +
                "reading BIGINT, " +
                "event_time TIMESTAMP_LTZ(3), " +
                "WATERMARK FOR event_time AS event_time" +
            ") WITH (" +
                "'connector' = 'datagen', " +
                "'rows-per-second' = '1', " +
                "'number-of-rows' = '0'" +
            ")"
        );

        TableResult result = tableEnv.executeSql(
            "SELECT * FROM DEBOUNCE(" +
                "input => TABLE empty_events PARTITION BY sensorid, " +
                "on_time => DESCRIPTOR(event_time)" +
            ")"
        );

        List<Row> rows = collectResults(result, 1);
        assertEquals(0, rows.size(), "Should have no events for empty input");
    }


    @Test
    void testDifferentDataTypes() throws Exception {
        tableEnv.executeSql(
            "CREATE TABLE mixed_types (" +
                "sensorid STRING, " +
                "reading BIGINT, " +
                "event_time TIMESTAMP_LTZ(3), " +
                "WATERMARK FOR event_time AS event_time" +
            ") WITH (" +
                "'connector' = 'datagen', " +
                "'rows-per-second' = '5', " +
                "'number-of-rows' = '3', " +
                "'fields.sensorid.kind' = 'sequence', " +
                "'fields.sensorid.start' = '1', " +
                "'fields.sensorid.end' = '1'" +
            ")"
        );

        TableResult result = tableEnv.executeSql(
            "SELECT * FROM DEBOUNCE(" +
                "input => TABLE mixed_types PARTITION BY sensorid, " +
                "on_time => DESCRIPTOR(event_time)" +
            ")"
        );

        List<Row> rows = collectResults(result, 3);
        assertTrue(rows.size() >= 1, "Should have at least one debounced event");
        for (Row row : rows) {
            assertEquals(5, row.getArity(), "Output should have 5 fields (partition key + 3 data fields + rowtime)");
            assertNotNull(row.getField(0), "Partition key should not be null");
            assertNotNull(row.getField(1), "sensorid should not be null");
            assertTrue(row.getField(1) instanceof String, "sensorid should be String");
            assertNotNull(row.getField(2), "reading should not be null");
            assertNotNull(row.getField(3), "event_time should not be null");
        }
    }


    @Test
    void testDebounceTimingBehavior() throws Exception {
        String testDataPath = getClass().getClassLoader().getResource("debounce-test-data.csv").getPath();

        tableEnv.executeSql(
            "CREATE TEMPORARY TABLE sensor_events (" +
                "sensorid STRING, " +
                "reading BIGINT, " +
                "event_time TIMESTAMP_LTZ(3), " +
                "WATERMARK FOR event_time AS event_time" +
            ") WITH (" +
                "'connector' = 'filesystem', " +
                "'path' = '" + testDataPath + "', " +
                "'format' = 'csv'" +
            ")"
        );

        TableResult result = tableEnv.executeSql(
            "SELECT * FROM DEBOUNCE(" +
                "input => TABLE sensor_events PARTITION BY sensorid, " +
                "on_time => DESCRIPTOR(event_time)" +
            ")"
        );

        List<Row> rows = collectResults(result, 10);

        assertEquals(5, rows.size(), "Should emit 5 events");

        // First event: sensor-C at 12:00:04 (last event for C, emitted at 12:00:14)
        Row cEvent = rows.get(0);
        assertEquals("sensor-C", cEvent.getField(0), "First event partition key should be sensor-C");
        assertEquals("sensor-C", cEvent.getField(1), "cEvent sensorid should be sensor-C");
        assertEquals(22L, cEvent.getField(2), "cEvent reading should be 22");
        assertNotNull(cEvent.getField(3), "cEvent event_time should not be null");

        // Second event: sensor-B at 12:00:13 (emitted at 12:00:23, before next B event at 12:00:30)
        Row firstBEvent = rows.get(1);
        assertEquals("sensor-B", firstBEvent.getField(0), "Second event partition key should be sensor-B");
        assertEquals("sensor-B", firstBEvent.getField(1), "firstBEvent sensorid should be sensor-B");
        assertEquals(24L, firstBEvent.getField(2), "firstBEvent reading should be 24");
        assertNotNull(firstBEvent.getField(3), "firstBEvent event_time should not be null");

        // Third event: sensor-A at 12:00:24 (last A event, emitted at 12:00:34)
        Row aEvent = rows.get(2);
        assertEquals("sensor-A", aEvent.getField(0), "Third event partition key should be sensor-A");
        assertEquals("sensor-A", aEvent.getField(1), "aEvent sensorid should be sensor-A");
        assertEquals(27L, aEvent.getField(2), "aEvent reading should be 27");
        assertNotNull(aEvent.getField(3), "aEvent event_time should not be null");

        // Fourth event: sensor-B at 12:00:30 (last B event, emitted at 12:00:40)
        Row secondBEvent = rows.get(3);
        assertEquals("sensor-B", secondBEvent.getField(0), "Fourth event partition key should be sensor-B");
        assertEquals("sensor-B", secondBEvent.getField(1), "secondBEvent sensorid should be sensor-B");
        assertEquals(28L, secondBEvent.getField(2), "secondBEvent reading should be 28");
        assertNotNull(secondBEvent.getField(3), "secondBEvent event_time should not be null");

        // Fifth event: sensor-D at 12:00:50 (dummy event to advance watermark, emitted at 12:01:00)
        Row dEvent = rows.get(4);
        assertEquals("sensor-D", dEvent.getField(0), "Fifth event partition key should be sensor-D");
        assertEquals("sensor-D", dEvent.getField(1), "dEvent sensorid should be sensor-D");
        assertEquals(0L, dEvent.getField(2), "dEvent reading should be 0");
        assertNotNull(dEvent.getField(3), "dEvent event_time should not be null");
    }


    @Test
    void testDebounceSuppressionWithinWindow() throws Exception {
        tableEnv.executeSql(
            "CREATE TABLE rapid_events (" +
                "sensorid STRING, " +
                "reading BIGINT, " +
                "event_time TIMESTAMP_LTZ(3), " +
                "WATERMARK FOR event_time AS event_time" +
            ") WITH (" +
                "'connector' = 'datagen', " +
                "'rows-per-second' = '10', " +
                "'number-of-rows' = '5', " +
                "'fields.sensorid.kind' = 'sequence', " +
                "'fields.sensorid.start' = '1', " +
                "'fields.sensorid.end' = '1'" +
            ")"
        );

        TableResult result = tableEnv.executeSql(
            "SELECT * FROM DEBOUNCE(" +
                "input => TABLE rapid_events PARTITION BY sensorid, " +
                "on_time => DESCRIPTOR(event_time)" +
            ")"
        );

        List<Row> rows = collectResults(result, 5);
        assertEquals(1, rows.size(), "Rapid events should debounce to 1 output");
    }
}
