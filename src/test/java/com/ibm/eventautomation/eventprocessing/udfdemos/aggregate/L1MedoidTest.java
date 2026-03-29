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
package com.ibm.eventautomation.eventprocessing.udfdemos.aggregate;

import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.table.api.TableResult;
import org.apache.flink.types.Row;
import org.apache.flink.util.CloseableIterator;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;


class L1MedoidTest {

    private TableEnvironment tableEnv;

    @BeforeEach
    void setUp() {
        tableEnv = TableEnvironment.create(EnvironmentSettings.newInstance().inBatchMode().build());
        tableEnv.createTemporarySystemFunction("L1_MEDOID", L1Medoid.class);
    }


    Double getMedoid(TableResult result) throws Exception {
        try (CloseableIterator<Row> iterator = result.collect()) {
            assertTrue(iterator.hasNext(), "Expected at least one result row");
            Row row = iterator.next();
            Double medoid = (Double) row.getField(0);
            assertFalse(iterator.hasNext(), "Expected only one result row");
            return medoid;
        }
    }


    @Test
    void testSimpleOddNumberOfValues() throws Exception {
        TableResult result = tableEnv.executeSql(
            "SELECT " +
                "L1_MEDOID(val) as medoid " +
            "FROM " +
                "(VALUES " +
                    "(1), (2), (3), (4), (5)" +
                ") AS T(val)"
        );

        assertEquals(3, getMedoid(result), 0.001);
    }


    @Test
    void testSimpleEvenNumberOfValues() throws Exception {
        TableResult result = tableEnv.executeSql(
            "SELECT " +
                "L1_MEDOID(val) as medoid " +
            "FROM " +
                "(VALUES " +
                    "(1), (2), (3), (4), (5)" +
                ") AS T(val)"
        );

        double medoid = getMedoid(result);
        assertTrue(medoid == 2.0 || medoid == 3.0, "Medoid should be 2 or 3");
    }


    @Test
    void testWithOutliers() throws Exception {
        TableResult result = tableEnv.executeSql(
            "SELECT " +
                "L1_MEDOID(val) as medoid " +
            "FROM " +
                "(VALUES " +
                    "(1), (2), (3), (4), (1000)" +
                ") AS T(val)"
        );

        assertEquals(3, getMedoid(result), 0.001);
    }


    @Test
    void testSingleValue() throws Exception {
        TableResult result = tableEnv.executeSql(
            "SELECT " +
                "L1_MEDOID(val) as medoid " +
            "FROM " +
                "(VALUES " +
                    "(789)" +
                ") AS T(val)"
        );

        assertEquals(789, getMedoid(result), 0.001);
    }


    @Test
    void testAllIdentical() throws Exception {
        TableResult result = tableEnv.executeSql(
            "SELECT " +
                "L1_MEDOID(val) as medoid " +
            "FROM " +
                "(VALUES " +
                    "(42), (42), (42), (42), (42), (42), (42)" +
                ") AS T(val)"
        );

        assertEquals(42, getMedoid(result), 0.001);
    }


    @Test
    void testNegativeValues() throws Exception {
        TableResult result = tableEnv.executeSql(
            "SELECT " +
                "L1_MEDOID(val) as medoid " +
            "FROM " +
                "(VALUES " +
                    "(-6), (-3), (-1), (1), (4)" +
                ") AS T(val)"
        );

        assertEquals(-1, getMedoid(result), 0.001);
    }


    @Test
    void testFloatingPointValues() throws Exception {
        TableResult result = tableEnv.executeSql(
            "SELECT " +
                "L1_MEDOID(val) as medoid " +
            "FROM " +
                "(VALUES " +
                    "(1.5), (2.5), (3.5), (4.5), (5.5)" +
                ") AS T(val)"
        );

        assertEquals(3.5, getMedoid(result), 0.001);
    }


    @Test
    void testIntegerType() throws Exception {
        TableResult result = tableEnv.executeSql(
            "SELECT " +
                "L1_MEDOID(CAST(val AS INT)) as medoid " +
            "FROM " +
                "(VALUES " +
                    "(10), (20), (30), (40), (50)" +
                ") AS T(val)"
        );

        assertEquals(30, getMedoid(result), 0.001);
    }


    @Test
    void testBigIntegerType() throws Exception {
        TableResult result = tableEnv.executeSql(
            "SELECT " +
                "L1_MEDOID(CAST(val AS BIGINT)) as medoid " +
            "FROM " +
                "(VALUES " +
                    "(100), (200), (300), (400), (500)" +
                ") AS T(val)"
        );

        assertEquals(300, getMedoid(result), 0.001);
    }


    @Test
    void testFloatType() throws Exception {
        TableResult result = tableEnv.executeSql(
            "SELECT " +
                "L1_MEDOID(CAST(val AS FLOAT)) as medoid " +
            "FROM " +
                "(VALUES " +
                    "(1.1), (2.2), (3.3), (4.4), (5.5)" +
                ") AS T(val)"
        );

        assertEquals(3.3, getMedoid(result), 0.001);
    }


    @Test
    void testDoubleType() throws Exception {
        TableResult result = tableEnv.executeSql(
            "SELECT " +
                "L1_MEDOID(CAST(val AS DOUBLE)) as medoid " +
            "FROM " +
                "(VALUES " +
                    "(10.5), (20.5), (30.5), (40.5), (50.5)" +
                ") AS T(val)"
        );

        assertEquals(30.5, getMedoid(result), 0.001);
    }


    @Test
    void testDecimalType() throws Exception {
        TableResult result = tableEnv.executeSql(
            "SELECT " +
                "L1_MEDOID(CAST(val AS DECIMAL(10, 2))) as medoid " +
            "FROM " +
                "(VALUES " +
                    "(10.1), (20.2), (30.3), (40.4), (50.5)" +
                ") AS T(val)"
        );

        assertEquals(30.3, getMedoid(result), 0.001);
    }


    @Test
    void testSomeNulls() throws Exception {
        TableResult result = tableEnv.executeSql(
            "SELECT " +
                "L1_MEDOID(CAST(val AS DECIMAL(10, 2))) as medoid " +
            "FROM " +
                "(VALUES " +
                    "(1), (2), " +
                    "(CAST(NULL AS INT)), " + // should be ignored
                    "(3), (4), " +
                    "(CAST(NULL AS INT)), " + // should be ignored
                    "(5)" +
                ") AS T(val)"
        );

        assertEquals(3, getMedoid(result), 0.001);
    }


    @Test
    void testAllNulls() throws Exception {
        TableResult result = tableEnv.executeSql(
            "SELECT " +
                "L1_MEDOID(val) as medoid " +
            "FROM " +
                "(VALUES " +
                    "(CAST(NULL AS INT)), " +
                    "(CAST(NULL AS INT))" +
                ") AS T(val)"
        );

        assertNull(getMedoid(result));
    }


    @Test
    void testGroupBy() throws Exception {
        TableResult result = tableEnv.executeSql(
            "SELECT " +
                "category, " +
                "L1_MEDOID(val) as medoid " +
            "FROM " +
                "(VALUES " +
                    "('A', 1),  ('A', 2),  ('A', 3),  ('A', 4),  ('A', 5), " +
                    "('B', 10), ('B', 20), ('B', 30), ('B', 40), ('B', 50)"  +
                ") AS T(category, val) " +
            "GROUP BY " +
                "category " +
            "ORDER BY " +
                "category"
        );

        try (CloseableIterator<Row> iterator = result.collect()) {
            assertTrue(iterator.hasNext());
            Row rowA = iterator.next();
            assertEquals("A", rowA.getField(0));
            assertEquals(3.0, (Double) rowA.getField(1), 0.001);

            assertTrue(iterator.hasNext());
            Row rowB = iterator.next();
            assertEquals("B", rowB.getField(0));
            assertEquals(30.0, (Double) rowB.getField(1), 0.001);

            assertFalse(iterator.hasNext());
        }
    }


    @Test
    void testLargeDataset() throws Exception {
        StringBuilder valuesBuilder = new StringBuilder();
        for (int i = 1; i <= 500; i++) {
            if (i > 1) valuesBuilder.append(", ");
            valuesBuilder.append("(").append(i).append(")");
        }

        TableResult result = tableEnv.executeSql(
            "SELECT " +
                "L1_MEDOID(val) as medoid " +
            "FROM " +
                "(VALUES " +
                    valuesBuilder.toString() +
                ") AS T(val)"
        );

        assertEquals(250.0, getMedoid(result), 1.0);
    }
}
