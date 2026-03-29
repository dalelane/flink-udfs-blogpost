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

import java.util.ArrayList;
import java.util.List;

import org.apache.flink.table.annotation.DataTypeHint;
import org.apache.flink.table.annotation.InputGroup;
import org.apache.flink.table.functions.AggregateFunction;

import com.ibm.eventautomation.eventprocessing.udfdemos.utils.Convert;

/**
 * Returns the value in the dataset that minimizes the sum of absolute
 * distances (L1 distance) to all other values. It can be used as an
 * alternative to built in average functions
 *
 * It is less sensitive to outliers than the mean, and guarantees
 * (unlike the median) to return an item that is one of the input values.
 *
 * Inputs: any numeric type
 * Output: DOUBLE
 *
 * Usage example:
 *   SELECT L1Medoid(price) FROM sales GROUP BY product_id
 */
public class L1Medoid extends AggregateFunction<Double, L1Medoid.L1MedoidAccumulator> {

    @Override
    public L1MedoidAccumulator createAccumulator() {
        return new L1MedoidAccumulator();
    }

    public void accumulate(
        L1MedoidAccumulator accumulator,
        @DataTypeHint(inputGroup = InputGroup.ANY) Object value)
    {
        if (value != null) {
            double doubleValue = Convert.convertToDouble(value);
            accumulator.values.add(doubleValue);
        }
    }

    public void retract(
        L1MedoidAccumulator accumulator,
        @DataTypeHint(inputGroup = InputGroup.ANY) Object value)
    {
        if (value != null) {
            double doubleValue = Convert.convertToDouble(value);
            accumulator.values.remove(doubleValue);
        }
    }

    public void merge(
        L1MedoidAccumulator accumulator,
        Iterable<L1MedoidAccumulator> it)
    {
        for (L1MedoidAccumulator other : it) {
            accumulator.values.addAll(other.values);
        }
    }

    public void resetAccumulator(L1MedoidAccumulator accumulator) {
        accumulator.values.clear();
    }


    @Override
    public Double getValue(L1MedoidAccumulator acc) {
        if (acc.values.isEmpty()) {
            return null;
        }

        if (acc.values.size() == 1) {
            return acc.values.get(0);
        }

        double minDistance = Double.MAX_VALUE;
        double medoid = acc.values.get(0);

        for (double candidate : acc.values) {
            double totalDistance = 0.0;

            for (double value : acc.values) {
                totalDistance += Math.abs(candidate - value);
            }

            if (totalDistance < minDistance) {
                minDistance = totalDistance;
                medoid = candidate;
            }
        }

        return medoid;
    }

    public static class L1MedoidAccumulator {
        public List<Double> values = new ArrayList<>();
    }
}
