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


class CreditCardChecksumTest {

    private TableEnvironment tableEnv;

    @BeforeEach
    void setUp() {
        tableEnv = TableEnvironment.create(EnvironmentSettings.newInstance().inBatchMode().build());
        tableEnv.createTemporarySystemFunction("CREDIT_CARD_CHECKSUM", CreditCardChecksum.class);
    }


    void checkResults(TableResult result, boolean expectedResult) throws Exception {
        try (CloseableIterator<Row> iterator = result.collect()) {
            while (iterator.hasNext()) {
                Row row = iterator.next();
                Boolean isValid = (Boolean) row.getField(1);
                assertEquals(expectedResult, isValid);
            }
        }
    }


    @Test
    void testValidCreditCardNumbersSQL() throws Exception {
        TableResult result = tableEnv.executeSql(
            "SELECT " +
                "card_number, " +
                "CREDIT_CARD_CHECKSUM(card_number) as is_valid " +
            "FROM " +
                "(VALUES " +
                    "  ('4532015112830366'), " +  // Visa
                    "  ('5425233430109903'), " +  // Mastercard
                    "  ('374245455400126'), " +   // Amex
                    "  ('6011000991300009')" +    // Discover
                ") AS Cards(card_number)"
        );

        checkResults(result, true);
    }


    @Test
    void testInvalidCreditCardNumbersSQL() throws Exception {
        TableResult result = tableEnv.executeSql(
            "SELECT " +
                "card_number, " +
                "CREDIT_CARD_CHECKSUM(card_number) as is_valid " +
            "FROM " +
                "(VALUES " +
                    "  ('4532015112830367'), " +
                    "  ('5425233430109904'), " +
                    "  ('374245455400127')" +
                ") AS Cards(card_number)"
        );

        checkResults(result, false);
    }


    @Test
    void testInvalidPatterns() throws Exception {
        TableResult result = tableEnv.executeSql(
            "SELECT " +
                "card_number, " +
                "CREDIT_CARD_CHECKSUM(card_number) as is_valid " +
            "FROM " +
                "(VALUES " +
                    "  (''), " +
                    "  (' '), " +
                    "  ('hello'), " +
                    "  ('xyz'), " +
                    "  ('@!£$%^&*()')" +
                ") AS Cards(card_number)"
        );

        checkResults(result, false);
    }


    @Test
    void testRegisteredFunctionName() throws Exception {
        TableResult result = tableEnv.executeSql(
            "SELECT '', CREDIT_CARD_CHECKSUM('4556337047838673') as is_valid"
        );

        checkResults(result, true);
    }


    @Test
    void testNullInput() throws Exception {
        TableResult result = tableEnv.executeSql(
            "SELECT " +
                "card_number, " +
                "CREDIT_CARD_CHECKSUM(card_number) as is_valid " +
            "FROM " +
                "(VALUES " +
                    "  (CAST(NULL AS STRING))" +
                ") AS Cards(card_number)"
        );

        checkResults(result, false);
    }
}
