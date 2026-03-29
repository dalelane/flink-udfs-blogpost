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

import java.time.LocalDateTime;
import java.time.LocalTime;

import org.apache.flink.table.annotation.DataTypeHint;
import org.apache.flink.table.annotation.FunctionHint;
import org.apache.flink.table.functions.TableFunction;
import org.apache.flink.types.Row;

/**
 * Splits a time span (defined by start/end timestamps) into daily intervals.
 *
 * Each output row represents the portion of the time span that falls within
 * a single day.
 *
 * This is defined as:
 *  for multi-day spans:
 *   - First day:   starts at input start time, ends at 23:59:59.999999999
 *   - Middle days: start at 00:00:00.000000000, end at 23:59:59.999999999
 *   - Last day:    starts at 00:00:00.000000000, ends at input end time
 *
 *  for single-day spans:
 *   - Output contains the original start and end times
 *
 * Inputs:  TIMESTAMP with any precision (0-9)
 * Outputs: TIMESTAMP(9)
 *
 * Usage example:
 *   SELECT * FROM MyTable, LATERAL TABLE(DailyIntervals(start_time, end_time))
 *
 * Example with input timestamps:
 *   Input: 2026-01-15 11:30:00 to 2026-01-18 03:45:00
 *   Output:
 *     Row 1: 2026-01-15 11:30:00.000000000 to 2026-01-15 23:59:59.999999999
 *     Row 2: 2026-01-16 00:00:00.000000000 to 2026-01-16 23:59:59.999999999
 *     Row 3: 2026-01-17 00:00:00.000000000 to 2026-01-17 23:59:59.999999999
 *     Row 4: 2026-01-18 00:00:00.000000000 to 2026-01-18 03:45:00.000000000
 *
 *   Input: 2026-02-21 08:00:00 to 2026-02-21 19:11:00
 *   Output:
 *     Row 1: 2026-02-21 08:00:00.000000000 to 2026-02-21 19:11:00.000000000
 *
 *   Input: 2026-03-03 00:00:00 to 2026-03-04 01:15:00
 *   Output:
 *     Row 1: 2026-03-03 00:00:00.000000000 to 2026-03-03 23:59:59.999999999
 *     Row 2: 2026-03-04 00:00:00.000000000 to 2026-03-04 01:15:00.000000000
 */
@FunctionHint(output = @DataTypeHint("ROW<start_time TIMESTAMP(9), end_time TIMESTAMP(9)>"))
public class DailyIntervals extends TableFunction<Row> {

    public void eval(LocalDateTime startTime, LocalDateTime endTime) {
        if (startTime == null || endTime == null || startTime.isAfter(endTime)) {
            return;
        }

        LocalDateTime currentStart = startTime;
        while (currentStart.isBefore(endTime) || currentStart.isEqual(endTime)) {
            LocalDateTime endOfDay = currentStart.toLocalDate().atTime(LocalTime.MAX);
            LocalDateTime currentEnd;

            // get end of the current day
            if (endTime.toLocalDate().isEqual(currentStart.toLocalDate())) {
                currentEnd = endTime;
            }
            else {
                currentEnd = endOfDay;
            }

            // emit the interval for this day
            collect(Row.of(currentStart, currentEnd));

            // if we've reached the end time, we are finished
            if (currentEnd.isEqual(endTime)) {
                break;
            }

            // move on to the next day
            currentStart = currentStart.toLocalDate().plusDays(1).atStartOfDay();
        }
    }
}
