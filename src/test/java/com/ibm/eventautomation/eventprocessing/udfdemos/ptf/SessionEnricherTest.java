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
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;


class SessionEnricherTest {

    private StreamTableEnvironment tableEnv;

    @BeforeEach
    void setUp() {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);
        tableEnv = StreamTableEnvironment.create(env, EnvironmentSettings.inStreamingMode());
        tableEnv.createTemporarySystemFunction("SESSION_ENRICHER", SessionEnricher.class);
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
    void testBasicSessionEnrichment() throws Exception {
        tableEnv.executeSql(
            "CREATE TABLE clickstream (" +
                "sessionid STRING, " +
                "eventid STRING, " +
                "type STRING, " +
                "context ROW<device ROW<type STRING, os STRING, resolution STRING>, browser ROW<name STRING, version STRING, useragent STRING, enabled ROW<cookies BOOLEAN, javascript BOOLEAN>>, ipaddress STRING, donottrack BOOLEAN>, " +
                "referrer STRING, " +
                "customer ROW<id STRING, name STRING, emails ARRAY<STRING>>, " +
                "url STRING, " +
                "product STRING, " +
                "`timestamp` STRING, " +
                "event_time TIMESTAMP(3), " +
                "WATERMARK FOR event_time AS event_time - INTERVAL '1' SECOND" +
            ") WITH (" +
                "'connector' = 'datagen', " +
                "'rows-per-second' = '10', " +
                "'number-of-rows' = '5', " +
                "'fields.sessionid.kind' = 'sequence', " +
                "'fields.sessionid.start' = '1', " +
                "'fields.sessionid.end' = '1'" +
            ")"
        );

        TableResult result = tableEnv.executeSql(
            "SELECT " +
                "sessionid, " +
                "session_duration_so_far, " +
                "event_count_in_session " +
            "FROM " +
                "SESSION_ENRICHER(" +
                    "input => TABLE clickstream PARTITION BY sessionid, " +
                    "on_time => DESCRIPTOR(event_time)" +
                ")"
        );

        List<Row> rows = collectResults(result, 5);
        assertTrue(rows.size() > 0, "Should have at least one enriched event");
        for (int i = 0; i < rows.size(); i++) {
            Integer eventCount = (Integer) rows.get(i).getField(2);
            assertNotNull(eventCount, "Event count should not be null");
            assertTrue(eventCount >= 1, "Event count should be at least 1");
            assertTrue(eventCount <= rows.size(), "Event count should not exceed total events");
        }
        for (Row row : rows) {
            Long duration = (Long) row.getField(1);
            assertNotNull(duration, "Duration should not be null");
            assertTrue(duration >= 0, "Duration should be non-negative");
        }
    }


    @Test
    void testMultipleSessions() throws Exception {
        tableEnv.executeSql(
            "CREATE TABLE clickstream (" +
                "sessionid STRING, " +
                "eventid STRING, " +
                "type STRING, " +
                "context ROW<device ROW<type STRING, os STRING, resolution STRING>, browser ROW<name STRING, version STRING, useragent STRING, enabled ROW<cookies BOOLEAN, javascript BOOLEAN>>, ipaddress STRING, donottrack BOOLEAN>, " +
                "referrer STRING, " +
                "customer ROW<id STRING, name STRING, emails ARRAY<STRING>>, " +
                "url STRING, " +
                "product STRING, " +
                "`timestamp` STRING, " +
                "event_time TIMESTAMP(3), " +
                "WATERMARK FOR event_time AS event_time - INTERVAL '1' SECOND" +
            ") WITH (" +
                "'connector' = 'datagen', " +
                "'rows-per-second' = '10', " +
                "'number-of-rows' = '10', " +
                "'fields.sessionid.kind' = 'sequence', " +
                "'fields.sessionid.start' = '1', " +
                "'fields.sessionid.end' = '3'" +
            ")"
        );

        TableResult result = tableEnv.executeSql(
            "SELECT " +
                "sessionid, " +
                "session_duration_so_far, " +
                "event_count_in_session " +
            "FROM " +
                "SESSION_ENRICHER(" +
                    "input => TABLE clickstream PARTITION BY sessionid, " +
                    "on_time => DESCRIPTOR(event_time)" +
                ")"
        );

        List<Row> rows = collectResults(result, 10);
        assertTrue(rows.size() > 0, "Should have enriched events");
        boolean hasMultipleSessions = rows.stream()
            .map(row -> row.getField(0))
            .distinct()
            .count() > 1;
        assertTrue(hasMultipleSessions, "Should have events from multiple sessions");

        for (Row row : rows) {
            assertNotNull(row.getField(0), "Session ID should not be null");
            assertNotNull(row.getField(1), "Duration should not be null");
            assertNotNull(row.getField(2), "Event count should not be null");

            Long duration = (Long) row.getField(1);
            Integer count = (Integer) row.getField(2);

            assertTrue(duration >= 0, "Duration should be non-negative");
            assertTrue(count >= 1, "Event count should be at least 1");
        }
    }


    @Test
    void testSessionDurationIncreases() throws Exception {
        tableEnv.executeSql(
            "CREATE TABLE clickstream (" +
                "sessionid STRING, " +
                "eventid STRING, " +
                "type STRING, " +
                "context ROW<device ROW<type STRING, os STRING, resolution STRING>, browser ROW<name STRING, version STRING, useragent STRING, enabled ROW<cookies BOOLEAN, javascript BOOLEAN>>, ipaddress STRING, donottrack BOOLEAN>, " +
                "referrer STRING, " +
                "customer ROW<id STRING, name STRING, emails ARRAY<STRING>>, " +
                "url STRING, " +
                "product STRING, " +
                "`timestamp` STRING, " +
                "event_time TIMESTAMP(3), " +
                "WATERMARK FOR event_time AS event_time - INTERVAL '1' SECOND" +
            ") WITH (" +
                "'connector' = 'datagen', " +
                "'rows-per-second' = '5', " +
                "'number-of-rows' = '5', " +
                "'fields.sessionid.kind' = 'sequence', " +
                "'fields.sessionid.start' = '1', " +
                "'fields.sessionid.end' = '1'" +
            ")"
        );

        TableResult result = tableEnv.executeSql(
            "SELECT " +
                "session_duration_so_far, " +
                "event_count_in_session " +
            "FROM " +
                "SESSION_ENRICHER(" +
                    "input => TABLE clickstream PARTITION BY sessionid, " +
                    "on_time => DESCRIPTOR(event_time)" +
                ")"
        );

        List<Row> rows = collectResults(result, 5);
        assertTrue(rows.size() >= 1, "Should have at least 1 event");

        Long firstDuration = (Long) rows.get(0).getField(0);
        assertEquals(0L, firstDuration, "First event should have 0 duration");

        if (rows.size() >= 2) {
            for (int i = 1; i < rows.size(); i++) {
                Long currentDuration = (Long) rows.get(i).getField(0);
                Long previousDuration = (Long) rows.get(i - 1).getField(0);
                assertTrue(currentDuration >= previousDuration,
                    "Duration should not decrease: event " + i + " has duration " +
                    currentDuration + " but previous was " + previousDuration);
            }
        }
    }


    @Test
    void testEventCountIncreases() throws Exception {
        tableEnv.executeSql(
            "CREATE TABLE clickstream (" +
                "sessionid STRING, " +
                "eventid STRING, " +
                "type STRING, " +
                "context ROW<device ROW<type STRING, os STRING, resolution STRING>, browser ROW<name STRING, version STRING, useragent STRING, enabled ROW<cookies BOOLEAN, javascript BOOLEAN>>, ipaddress STRING, donottrack BOOLEAN>, " +
                "referrer STRING, " +
                "customer ROW<id STRING, name STRING, emails ARRAY<STRING>>, " +
                "url STRING, " +
                "product STRING, " +
                "`timestamp` STRING, " +
                "event_time TIMESTAMP(3), " +
                "WATERMARK FOR event_time AS event_time - INTERVAL '1' SECOND" +
            ") WITH (" +
                "'connector' = 'datagen', " +
                "'rows-per-second' = '5', " +
                "'number-of-rows' = '5', " +
                "'fields.sessionid.kind' = 'sequence', " +
                "'fields.sessionid.start' = '1', " +
                "'fields.sessionid.end' = '1'" +
            ")"
        );

        TableResult result = tableEnv.executeSql(
            "SELECT " +
                "event_count_in_session " +
            "FROM " +
                "SESSION_ENRICHER(" +
                    "input => TABLE clickstream PARTITION BY sessionid, " +
                    "on_time => DESCRIPTOR(event_time)" +
                ")"
        );

        List<Row> rows = collectResults(result, 5);
        assertTrue(rows.size() >= 1, "Should have at least 1 event");

        Integer firstCount = (Integer) rows.get(0).getField(0);
        assertEquals(1, firstCount, "First event should have count of 1");

        if (rows.size() >= 2) {
            for (int i = 1; i < rows.size(); i++) {
                Integer currentCount = (Integer) rows.get(i).getField(0);
                Integer previousCount = (Integer) rows.get(i - 1).getField(0);
                assertEquals(previousCount + 1, currentCount,
                    "Event count should increment by 1 for each event");
            }
        }
    }


    @Test
    void testOutputSchema() throws Exception {
        tableEnv.executeSql(
            "CREATE TABLE clickstream (" +
                "sessionid STRING, " +
                "eventid STRING, " +
                "type STRING, " +
                "context ROW<device ROW<type STRING, os STRING, resolution STRING>, browser ROW<name STRING, version STRING, useragent STRING, enabled ROW<cookies BOOLEAN, javascript BOOLEAN>>, ipaddress STRING, donottrack BOOLEAN>, " +
                "referrer STRING, " +
                "customer ROW<id STRING, name STRING, emails ARRAY<STRING>>, " +
                "url STRING, " +
                "product STRING, " +
                "`timestamp` STRING, " +
                "event_time TIMESTAMP(3), " +
                "WATERMARK FOR event_time AS event_time - INTERVAL '1' SECOND" +
            ") WITH (" +
                "'connector' = 'datagen', " +
                "'rows-per-second' = '5', " +
                "'number-of-rows' = '1', " +
                "'fields.sessionid.kind' = 'sequence', " +
                "'fields.sessionid.start' = '1', " +
                "'fields.sessionid.end' = '1'" +
            ")"
        );

        TableResult result = tableEnv.executeSql(
            "SELECT " +
                "* " +
            "FROM " +
                "SESSION_ENRICHER(" +
                    "input => TABLE clickstream PARTITION BY sessionid, " +
                    "on_time => DESCRIPTOR(event_time)" +
                ")"
        );

        List<Row> rows = collectResults(result, 1);
        assertEquals(1, rows.size(), "Should have one event");

        Row row = rows.get(0);
        assertEquals(14, row.getArity(), "Output should have 14 fields");

        Object duration = row.getField(10);
        assertTrue(duration instanceof Long, "Duration should be Long type");

        Object count = row.getField(11);
        assertTrue(count instanceof Integer, "Count should be Integer type");

        Object typeCounts = row.getField(12);
        assertTrue(typeCounts instanceof Map, "Event type counts should be Map type");
    }


    @Test
    void testEventTypeCountsWithInterleavedSessions() throws Exception {
        // Test that event type counts are correctly tracked per session
        // This verifies that:
        // 1. Each session maintains its own event type counts
        // 2. State is properly isolated between sessions (interleaved events)
        // 3. Event type counts accumulate correctly as events arrive

        // Test data in event-type-counts-test-data.csv contains 18 events across 3 sessions:
        // session-1: LOGIN(1), SEARCH(2), ADD_TO_CART(2), REMOVE_FROM_CART(1), CHECKOUT(1) = 7 events
        // session-2: SEARCH(2), ADD_TO_CART(2), LOGIN(1), REMOVE_FROM_CART(1) = 6 events
        // session-3: ADD_TO_CART(2), SEARCH(1), CHECKOUT(1), LOGIN(1) = 5 events

        // Get the path to the test resource file
        String testDataPath = getClass().getClassLoader().getResource("event-type-counts-test-data.csv").getPath();

        tableEnv.executeSql(
            "CREATE TEMPORARY TABLE clickstream_csv (" +
                "sessionid STRING, " +
                "eventid STRING, " +
                "type STRING, " +
                "context_str STRING, " +
                "referrer STRING, " +
                "customer_str STRING, " +
                "url STRING, " +
                "product STRING, " +
                "`timestamp` STRING, " +
                "event_time TIMESTAMP(3), " +
                "WATERMARK FOR event_time AS event_time - INTERVAL '1' SECOND" +
            ") WITH (" +
                "'connector' = 'filesystem', " +
                "'path' = '" + testDataPath + "', " +
                "'format' = 'csv'" +
            ")"
        );

        tableEnv.executeSql(
            "CREATE TEMPORARY VIEW clickstream AS " +
            "SELECT " +
                "sessionid, " +
                "eventid, " +
                "type, " +
                "CAST(NULL AS ROW<device ROW<type STRING, os STRING, resolution STRING>, browser ROW<name STRING, version STRING, useragent STRING, enabled ROW<cookies BOOLEAN, javascript BOOLEAN>>, ipaddress STRING, donottrack BOOLEAN>) AS context, " +
                "referrer, " +
                "CAST(NULL AS ROW<id STRING, name STRING, emails ARRAY<STRING>>) AS customer, " +
                "url, " +
                "product, " +
                "`timestamp`, " +
                "event_time " +
            "FROM clickstream_csv"
        );

        TableResult result = tableEnv.executeSql(
            "SELECT " +
                "sessionid, " +
                "event_count_in_session, " +
                "event_type_counts " +
            "FROM " +
                "SESSION_ENRICHER(" +
                    "input => TABLE clickstream PARTITION BY sessionid, " +
                    "on_time => DESCRIPTOR(event_time)" +
                ")"
        );

        List<Row> rows = collectResults(result, 18);
        assertEquals(18, rows.size(), "Should have exactly 18 events");

        Row lastSession1Event = null;
        Row lastSession2Event = null;
        Row lastSession3Event = null;
        for (Row row : rows) {
            String sessionId = (String) row.getField(0);
            Integer eventCount = (Integer) row.getField(1);
            @SuppressWarnings("unchecked")
            Map<String, Integer> eventTypeCounts = (Map<String, Integer>) row.getField(2);

            assertNotNull(sessionId, "Session ID should not be null");
            assertNotNull(eventCount, "Event count should not be null");
            assertNotNull(eventTypeCounts, "Event type counts should not be null");
            assertTrue(eventCount >= 1, "Event count should be at least 1");
            assertFalse(eventTypeCounts.isEmpty(), "Event type counts should not be empty");

            int sumOfTypeCounts = eventTypeCounts.values().stream().mapToInt(Integer::intValue).sum();
            assertEquals(eventCount, sumOfTypeCounts,
                "Sum of event type counts should equal total event count for " + sessionId);

            if ("session-1".equals(sessionId)) {
                lastSession1Event = row;
            }
            else if ("session-2".equals(sessionId)) {
                lastSession2Event = row;
            }
            else if ("session-3".equals(sessionId)) {
                lastSession3Event = row;
            }
        }

        assertNotNull(lastSession1Event, "Should have events for session-1");
        assertEquals(7, (Integer) lastSession1Event.getField(1), "Session-1 should have 7 events");
        @SuppressWarnings("unchecked")
        Map<String, Integer> session1TypeCounts = (Map<String, Integer>) lastSession1Event.getField(2);
        assertEquals(1, session1TypeCounts.get("LOGIN"), "Session-1 should have 1 LOGIN");
        assertEquals(2, session1TypeCounts.get("SEARCH"), "Session-1 should have 2 SEARCH");
        assertEquals(2, session1TypeCounts.get("ADD_TO_CART"), "Session-1 should have 2 ADD_TO_CART");
        assertEquals(1, session1TypeCounts.get("REMOVE_FROM_CART"), "Session-1 should have 1 REMOVE_FROM_CART");
        assertEquals(1, session1TypeCounts.get("CHECKOUT"), "Session-1 should have 1 CHECKOUT");

        assertNotNull(lastSession2Event, "Should have events for session-2");
        assertEquals(6, (Integer) lastSession2Event.getField(1), "Session-2 should have 6 events");
        @SuppressWarnings("unchecked")
        Map<String, Integer> session2TypeCounts = (Map<String, Integer>) lastSession2Event.getField(2);
        assertEquals(2, session2TypeCounts.get("SEARCH"), "Session-2 should have 2 SEARCH");
        assertEquals(2, session2TypeCounts.get("ADD_TO_CART"), "Session-2 should have 2 ADD_TO_CART");
        assertEquals(1, session2TypeCounts.get("LOGIN"), "Session-2 should have 1 LOGIN");
        assertEquals(1, session2TypeCounts.get("REMOVE_FROM_CART"), "Session-2 should have 1 REMOVE_FROM_CART");
        assertNull(session2TypeCounts.get("CHECKOUT"), "Session-2 should have no CHECKOUT events");

        assertNotNull(lastSession3Event, "Should have events for session-3");
        assertEquals(5, (Integer) lastSession3Event.getField(1), "Session-3 should have 5 events");
        @SuppressWarnings("unchecked")
        Map<String, Integer> session3TypeCounts = (Map<String, Integer>) lastSession3Event.getField(2);
        assertEquals(2, session3TypeCounts.get("ADD_TO_CART"), "Session-3 should have 2 ADD_TO_CART");
        assertEquals(1, session3TypeCounts.get("SEARCH"), "Session-3 should have 1 SEARCH");
        assertEquals(1, session3TypeCounts.get("CHECKOUT"), "Session-3 should have 1 CHECKOUT");
        assertEquals(1, session3TypeCounts.get("LOGIN"), "Session-3 should have 1 LOGIN");
        assertNull(session3TypeCounts.get("REMOVE_FROM_CART"), "Session-3 should have no REMOVE_FROM_CART events");
    }
}
