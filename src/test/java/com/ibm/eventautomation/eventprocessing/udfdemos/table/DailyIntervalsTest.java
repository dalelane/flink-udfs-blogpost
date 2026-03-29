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
package com.ibm.eventautomation.eventprocessing.udfdemos.table;

import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.table.api.TableResult;
import org.apache.flink.types.Row;
import org.apache.flink.util.CloseableIterator;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;


class DailyIntervalsTest {

    private TableEnvironment tableEnv;

    @BeforeEach
    void setUp() {
        tableEnv = TableEnvironment.create(EnvironmentSettings.newInstance().inBatchMode().build());
        tableEnv.createTemporarySystemFunction("DAILY_INTERVALS", DailyIntervals.class);
    }


    List<Row> collectResults(TableResult result) throws Exception {
        List<Row> rows = new ArrayList<>();
        try (CloseableIterator<Row> iterator = result.collect()) {
            while (iterator.hasNext()) {
                rows.add(iterator.next());
            }
        }
        return rows;
    }


    @Test
    void testMultiDaySpan() throws Exception {
        TableResult result = tableEnv.executeSql(
            "SELECT " +
                "start_time, end_time " +
            "FROM " +
                "(VALUES (" +
                    "TIMESTAMP '2026-01-15 11:30:00', " +
                    "TIMESTAMP '2026-01-18 03:45:00'  " +
                ")) AS T(start_ts, end_ts), " +
            "LATERAL TABLE(DAILY_INTERVALS(start_ts, end_ts))"
        );

        List<Row> rows = collectResults(result);
        assertEquals(4, rows.size(), "Should produce 4 daily intervals");

        // First day: 15th Jan 11:30:00 to 23:59:59.999999999
        LocalDateTime start1 = (LocalDateTime) rows.get(0).getField(0);
        LocalDateTime end1 = (LocalDateTime) rows.get(0).getField(1);
        assertEquals(LocalDateTime.of(2026, 1, 15, 11, 30, 0), start1);
        assertEquals(LocalDateTime.of(2026, 1, 15, 23, 59, 59, 999999999), end1);

        // Second day: 16th Jan 00:00:00 to 23:59:59.999999999
        LocalDateTime start2 = (LocalDateTime) rows.get(1).getField(0);
        LocalDateTime end2 = (LocalDateTime) rows.get(1).getField(1);
        assertEquals(LocalDateTime.of(2026, 1, 16, 0, 0, 0), start2);
        assertEquals(LocalDateTime.of(2026, 1, 16, 23, 59, 59, 999999999), end2);

        // Third day: 17th Jan 00:00:00 to 23:59:59.999999999
        LocalDateTime start3 = (LocalDateTime) rows.get(2).getField(0);
        LocalDateTime end3 = (LocalDateTime) rows.get(2).getField(1);
        assertEquals(LocalDateTime.of(2026, 1, 17, 0, 0, 0), start3);
        assertEquals(LocalDateTime.of(2026, 1, 17, 23, 59, 59, 999999999), end3);

        // Fourth day: 18th Jan 00:00:00 to 03:45:00
        LocalDateTime start4 = (LocalDateTime) rows.get(3).getField(0);
        LocalDateTime end4 = (LocalDateTime) rows.get(3).getField(1);
        assertEquals(LocalDateTime.of(2026, 1, 18, 0, 0, 0), start4);
        assertEquals(LocalDateTime.of(2026, 1, 18, 3, 45, 0), end4);
    }


    @Test
    void testSingleDaySpan() throws Exception {
        TableResult result = tableEnv.executeSql(
            "SELECT " +
                "start_time, end_time " +
            "FROM " +
                "(VALUES (" +
                    "TIMESTAMP '2026-02-21 08:00:00', " +
                    "TIMESTAMP '2026-02-21 19:11:00'  " +
                ")) AS T(start_ts, end_ts), " +
            "LATERAL TABLE(DAILY_INTERVALS(start_ts, end_ts))"
        );

        List<Row> rows = collectResults(result);
        assertEquals(1, rows.size(), "Should produce 1 interval for same-day span");

        LocalDateTime start = (LocalDateTime) rows.get(0).getField(0);
        LocalDateTime end = (LocalDateTime) rows.get(0).getField(1);
        assertEquals(LocalDateTime.of(2026, 2, 21, 8, 0, 0), start);
        assertEquals(LocalDateTime.of(2026, 2, 21, 19, 11, 0), end);
    }


    @Test
    void testTwoDaySpan() throws Exception {
        TableResult result = tableEnv.executeSql(
            "SELECT " +
                "start_time, end_time " +
            "FROM " +
                "(VALUES (" +
                    "TIMESTAMP '2026-03-03 00:00:00', " +
                    "TIMESTAMP '2026-03-04 01:15:00'  " +
                ")) AS T(start_ts, end_ts), " +
            "LATERAL TABLE(DAILY_INTERVALS(start_ts, end_ts))"
        );

        List<Row> rows = collectResults(result);
        assertEquals(2, rows.size(), "Should produce 2 daily intervals");

        // First day: 3rd March 00:00:00 to 23:59:59.999999999
        LocalDateTime start1 = (LocalDateTime) rows.get(0).getField(0);
        LocalDateTime end1 = (LocalDateTime) rows.get(0).getField(1);
        assertEquals(LocalDateTime.of(2026, 3, 3, 0, 0, 0), start1);
        assertEquals(LocalDateTime.of(2026, 3, 3, 23, 59, 59, 999999999), end1);

        // Second day: 4th March 00:00:00 to 01:15:00
        LocalDateTime start2 = (LocalDateTime) rows.get(1).getField(0);
        LocalDateTime end2 = (LocalDateTime) rows.get(1).getField(1);
        assertEquals(LocalDateTime.of(2026, 3, 4, 0, 0, 0), start2);
        assertEquals(LocalDateTime.of(2026, 3, 4, 1, 15, 0), end2);
    }


    @Test
    void testSameTimestamp() throws Exception {
        TableResult result = tableEnv.executeSql(
            "SELECT " +
                "start_time, end_time " +
            "FROM " +
                "(VALUES (" +
                    "TIMESTAMP '2026-05-10 12:00:00', " +
                    "TIMESTAMP '2026-05-10 12:00:00'  " +
                ")) AS T(start_ts, end_ts), " +
            "LATERAL TABLE(DAILY_INTERVALS(start_ts, end_ts))"
        );

        List<Row> rows = collectResults(result);
        assertEquals(1, rows.size(), "Should produce 1 interval even for same timestamp");

        LocalDateTime start = (LocalDateTime) rows.get(0).getField(0);
        LocalDateTime end = (LocalDateTime) rows.get(0).getField(1);
        assertEquals(LocalDateTime.of(2026, 5, 10, 12, 0, 0), start);
        assertEquals(LocalDateTime.of(2026, 5, 10, 12, 0, 0), end);
    }


    @Test
    void testMidnightToMidnight() throws Exception {
        TableResult result = tableEnv.executeSql(
            "SELECT " +
                "start_time, end_time " +
            "FROM " +
                "(VALUES (" +
                    "TIMESTAMP '2026-06-15 00:00:00', " +
                    "TIMESTAMP '2026-06-16 00:00:00'  " +
                ")) AS T(start_ts, end_ts), " +
            "LATERAL TABLE(DAILY_INTERVALS(start_ts, end_ts))"
        );

        List<Row> rows = collectResults(result);
        assertEquals(2, rows.size(), "Should produce 2 intervals");

        // First day: full day
        LocalDateTime start1 = (LocalDateTime) rows.get(0).getField(0);
        LocalDateTime end1 = (LocalDateTime) rows.get(0).getField(1);
        assertEquals(LocalDateTime.of(2026, 6, 15, 0, 0, 0), start1);
        assertEquals(LocalDateTime.of(2026, 6, 15, 23, 59, 59, 999999999), end1);

        // Second day: just the midnight moment
        LocalDateTime start2 = (LocalDateTime) rows.get(1).getField(0);
        LocalDateTime end2 = (LocalDateTime) rows.get(1).getField(1);
        assertEquals(LocalDateTime.of(2026, 6, 16, 0, 0, 0), start2);
        assertEquals(LocalDateTime.of(2026, 6, 16, 0, 0, 0), end2);
    }


    @Test
    void testNullStartTime() throws Exception {
        TableResult result = tableEnv.executeSql(
            "SELECT " +
                "start_time, end_time " +
            "FROM " +
                "(VALUES (" +
                    "CAST(NULL AS TIMESTAMP), " +
                    "TIMESTAMP '2026-01-15 12:00:00'" +
                ")) AS T(start_ts, end_ts), " +
            "LATERAL TABLE(DAILY_INTERVALS(start_ts, end_ts))"
        );

        List<Row> rows = collectResults(result);
        assertEquals(0, rows.size(), "Should produce no results for null start time");
    }


    @Test
    void testNullEndTime() throws Exception {
        TableResult result = tableEnv.executeSql(
            "SELECT " +
                "start_time, end_time " +
            "FROM " +
                "(VALUES (" +
                    "TIMESTAMP '2026-01-15 12:00:00', " +
                    "CAST(NULL AS TIMESTAMP)" +
                ")) AS T(start_ts, end_ts), " +
            "LATERAL TABLE(DAILY_INTERVALS(start_ts, end_ts))"
        );

        List<Row> rows = collectResults(result);
        assertEquals(0, rows.size(), "Should produce no results for null end time");
    }


    @Test
    void testInvertedTimeRange() throws Exception {
        TableResult result = tableEnv.executeSql(
            "SELECT " +
                "start_time, end_time " +
            "FROM " +
                "(VALUES (" +
                    "TIMESTAMP '2026-01-18 12:00:00', " +
                    "TIMESTAMP '2026-01-15 12:00:00'  " +
                ")) AS T(start_ts, end_ts), " +
            "LATERAL TABLE(DAILY_INTERVALS(start_ts, end_ts))"
        );

        List<Row> rows = collectResults(result);
        assertEquals(0, rows.size(), "Should produce no results when end is before start");
    }


    @Test
    void testWithDifferentPrecisions() throws Exception {
        TableResult result = tableEnv.executeSql(
            "SELECT " +
                "start_time, end_time " +
            "FROM " +
                "(VALUES (" +
                    "TIMESTAMP '2026-07-01 10:30:45.123', " +
                    "TIMESTAMP '2026-07-02 14:15:30.456'  " +
                ")) AS T(start_ts, end_ts), " +
            "LATERAL TABLE(DAILY_INTERVALS(start_ts, end_ts))"
        );

        List<Row> rows = collectResults(result);
        assertEquals(2, rows.size(), "Should handle millisecond precision");

        LocalDateTime start1 = (LocalDateTime) rows.get(0).getField(0);
        assertEquals(123000000, start1.getNano(), "Should preserve millisecond precision as nanoseconds");
    }


    @Test
    void testMultipleRowsInTable() throws Exception {
        TableResult result = tableEnv.executeSql(
            "SELECT " +
                "input_id, start_time, end_time " +
            "FROM " +
                "(VALUES " +
                    "(1, TIMESTAMP '2026-08-01 10:00:00', TIMESTAMP '2026-08-01 20:00:00'), " +
                    "(2, TIMESTAMP '2026-08-05 08:00:00', TIMESTAMP '2026-08-07 16:00:00')" +
                ") AS T(input_id, start_ts, end_ts), " +
            "LATERAL TABLE(DAILY_INTERVALS(start_ts, end_ts))"
        );

        List<Row> rows = collectResults(result);
        assertEquals(4, rows.size(), "Should produce 1 interval for first row, 3 for second row");

        assertEquals(1, rows.get(0).getField(0));

        assertEquals(2, rows.get(1).getField(0));
        assertEquals(2, rows.get(2).getField(0));
        assertEquals(2, rows.get(3).getField(0));
    }


    @Test
    void testSevenDaySpan() throws Exception {
        TableResult result = tableEnv.executeSql(
            "SELECT " +
                "start_time, end_time " +
            "FROM " +
                "(VALUES (" +
                    "TIMESTAMP '2026-09-01 00:00:00', " +
                    "TIMESTAMP '2026-09-08 00:00:00'  " +
                ")) AS T(start_ts, end_ts), " +
            "LATERAL TABLE(DAILY_INTERVALS(start_ts, end_ts))"
        );

        List<Row> rows = collectResults(result);
        assertEquals(8, rows.size(), "Should produce 8 intervals for 7 full days plus midnight");

        for (int i = 0; i < rows.size(); i++) {
            LocalDateTime start = (LocalDateTime) rows.get(i).getField(0);
            LocalDateTime end = (LocalDateTime) rows.get(i).getField(1);

            if (i > 0) {
                assertEquals(0, start.getHour(), "Day " + i + " should start at midnight");
                assertEquals(0, start.getMinute());
                assertEquals(0, start.getSecond());
            }

            if (i < rows.size() - 1) {
                assertEquals(23, end.getHour(), "Day " + i + " should end at 23:59:59.999999999");
                assertEquals(59, end.getMinute());
                assertEquals(59, end.getSecond());
                assertEquals(999999999, end.getNano());
            }
        }
    }


    @Test
    void testEndOfDayPrecision() throws Exception {
        TableResult result = tableEnv.executeSql(
            "SELECT " +
                "start_time, end_time " +
            "FROM " +
                "(VALUES (" +
                    "TIMESTAMP '2026-10-01 12:00:00', " +
                    "TIMESTAMP '2026-10-02 12:00:00'  " +
                ")) AS T(start_ts, end_ts), " +
            "LATERAL TABLE(DAILY_INTERVALS(start_ts, end_ts))"
        );

        List<Row> rows = collectResults(result);
        LocalDateTime end1 = (LocalDateTime) rows.get(0).getField(1);

        assertEquals(23, end1.getHour());
        assertEquals(59, end1.getMinute());
        assertEquals(59, end1.getSecond());
        assertEquals(999999999, end1.getNano(), "End of day should be nanosecond-precise");
    }
}
