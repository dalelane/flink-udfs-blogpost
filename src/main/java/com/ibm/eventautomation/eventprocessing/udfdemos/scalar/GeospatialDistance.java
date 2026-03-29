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

import java.math.BigDecimal;

import org.apache.flink.table.annotation.DataTypeHint;
import org.apache.flink.table.functions.ScalarFunction;

import com.ibm.eventautomation.eventprocessing.udfdemos.utils.Convert;

/**
 * Implements the Haversine function which can be used to provide
 * an approximate estimate of the distance between two geographic
 * coordinates.
 *
 * Inputs: DECIMAL values with latitude/longitude coordinates
 * Output: DOUBLE with the distance in kilometres
 */
public class GeospatialDistance extends ScalarFunction {

    public @DataTypeHint("DOUBLE") Double eval(
        @DataTypeHint(value = "DECIMAL(10, 6)", bridgedTo = BigDecimal.class) Object lat1,
        @DataTypeHint(value = "DECIMAL(10, 6)", bridgedTo = BigDecimal.class) Object lon1,
        @DataTypeHint(value = "DECIMAL(10, 6)", bridgedTo = BigDecimal.class) Object lat2,
        @DataTypeHint(value = "DECIMAL(10, 6)", bridgedTo = BigDecimal.class) Object lon2)
    {
        if (lat1 == null || lon1 == null || lat2 == null || lon2 == null) {
            return null;
        }

        double lat1Double = Convert.convertToDouble(lat1);
        double lon1Double = Convert.convertToDouble(lon1);
        double lat2Double = Convert.convertToDouble(lat2);
        double lon2Double = Convert.convertToDouble(lon2);

        double lat1Rad = Math.toRadians(lat1Double);
        double lon1Rad = Math.toRadians(lon1Double);
        double lat2Rad = Math.toRadians(lat2Double);
        double lon2Rad = Math.toRadians(lon2Double);

        double dLat = lat2Rad - lat1Rad;
        double dLon = lon2Rad - lon1Rad;

        double a = Math.sin(dLat / 2) * Math.sin(dLat / 2) +
                   Math.cos(lat1Rad) * Math.cos(lat2Rad) *
                   Math.sin(dLon / 2) * Math.sin(dLon / 2);
        double c = 2 * Math.atan2(Math.sqrt(a), Math.sqrt(1 - a));

        final double EARTH_RADIUS_KM = 6371.0;
        return EARTH_RADIUS_KM * c;
    }
}
