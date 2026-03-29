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
package com.ibm.eventautomation.eventprocessing.udfdemos.scalar;

import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.table.api.TableResult;
import org.apache.flink.types.Row;
import org.apache.flink.util.CloseableIterator;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;


class GeospatialDistanceTest {

    private TableEnvironment tableEnv;

    @BeforeEach
    void setUp() {
        tableEnv = TableEnvironment.create(EnvironmentSettings.newInstance().inBatchMode().build());
        tableEnv.createTemporarySystemFunction("GEOSPATIAL_DISTANCE", GeospatialDistance.class);
    }


    void checkResults(TableResult result, double expectedDistanceKm, double toleranceKm) throws Exception {
        try (CloseableIterator<Row> iterator = result.collect()) {
            while (iterator.hasNext()) {
                Row row = iterator.next();
                Double distance = (Double) row.getField(0);
                assertEquals(expectedDistanceKm, distance, toleranceKm);
            }
        }
    }



    @Test
    void testNewYorkAndLondon() throws Exception {
        TableResult result = tableEnv.executeSql(
            "SELECT " +
                "GEOSPATIAL_DISTANCE(" +
                    "40.7128, -74.0060, " + // New York
                    "51.5074, -0.1278" +    // London
                ") as distance"
        );

        checkResults(result, 5570, 10);
    }


    @Test
    void testTokyoAndSydney() throws Exception {
        TableResult result = tableEnv.executeSql(
            "SELECT " +
                "GEOSPATIAL_DISTANCE(" +
                    "35.6762, 139.6503, " + // Tokyo
                    "-33.8688, 151.2093"  + // Sydney
                    ") as distance"
        );

        checkResults(result, 7823, 10);
    }


    @Test
    void testSameLocation() throws Exception {
        TableResult result = tableEnv.executeSql(
            "SELECT " +
                "GEOSPATIAL_DISTANCE(" +
                    "40.7128, -74.0060, " +
                    "40.7128, -74.0060" +
                ") as distance"
        );

        checkResults(result, 0, 1);
    }


    @Test
    void testDecimal() throws Exception {
        TableResult result = tableEnv.executeSql(
            "SELECT " +
                "GEOSPATIAL_DISTANCE(" +
                    "CAST(48.8566 AS DECIMAL(10, 6)), CAST(2.3522 AS DECIMAL(10, 6)), " + // Paris
                    "CAST(52.5200 AS DECIMAL(10, 6)), CAST(13.4050 AS DECIMAL(10, 6)) " + // Berlin
                ") as distance"
        );

        checkResults(result, 878, 5);
    }


    @Test
    void testFloat() throws Exception {
        TableResult result = tableEnv.executeSql(
            "SELECT " +
                "GEOSPATIAL_DISTANCE(" +
                    "CAST(34.0522 AS FLOAT), CAST(-118.2437 AS FLOAT), " + // Los Angeles
                    "CAST(37.7749 AS FLOAT), CAST(-122.4194 AS FLOAT)  " + // San Francisco
                ") as distance"
        );

        checkResults(result, 559, 5);
    }


    @Test
    void testDouble() throws Exception {
        TableResult result = tableEnv.executeSql(
            "SELECT " +
                "GEOSPATIAL_DISTANCE(" +
                    "CAST(19.0760 AS DOUBLE), CAST(72.8777 AS DOUBLE), " + // Mumbai
                    "CAST(25.2048 AS DOUBLE), CAST(55.2708 AS DOUBLE)  " + // Dubai
                ") as distance"
        );

        checkResults(result, 1937, 10);
    }


    @Test
    void testDistanceWithNullValues() throws Exception {
        TableResult result = tableEnv.executeSql(
            "SELECT GEOSPATIAL_DISTANCE(NULL, -74.0060, 51.5074, -0.1278) as distance"
        );

        try (CloseableIterator<Row> iterator = result.collect()) {
            assertTrue(iterator.hasNext());
            Row row = iterator.next();
            assertNull(row.getField(0));
        }
    }


    @Test
    void testMultipleDistancesInQuery() throws Exception {
        TableResult result = tableEnv.executeSql(
            "SELECT " +
                "city1, city2, " +
                "GEOSPATIAL_DISTANCE(lat1, lon1, lat2, lon2) as distance " +
            "FROM " +
                "(VALUES " +
                    "('New York', 'London', 40.7128, -74.0060,  51.5074,  -0.1278), " +
                    "('Tokyo',    'Sydney', 35.6762, 139.6503, -33.8688, 151.2093), " +
                    "('Paris',    'Berlin', 48.8566,   2.3522,  52.5200,  13.4050)" +
                ") AS Locations(city1, city2, lat1, lon1, lat2, lon2)"
        );

        int count = 0;
        try (CloseableIterator<Row> iterator = result.collect()) {
            while (iterator.hasNext()) {
                Row row = iterator.next();
                Double distance = (Double) row.getField(2);
                assertNotNull(distance);
                assertTrue(distance > 0);
                count++;
            }
        }
        assertEquals(3, count);
    }
}

