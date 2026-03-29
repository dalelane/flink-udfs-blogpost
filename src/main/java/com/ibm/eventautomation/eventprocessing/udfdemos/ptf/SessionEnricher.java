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

import static org.apache.flink.table.annotation.ArgumentTrait.REQUIRE_ON_TIME;
import static org.apache.flink.table.annotation.ArgumentTrait.SCALAR;
import static org.apache.flink.table.annotation.ArgumentTrait.SET_SEMANTIC_TABLE;

import java.util.HashMap;
import java.util.Map;

import org.apache.flink.table.annotation.ArgumentHint;
import org.apache.flink.table.annotation.DataTypeHint;
import org.apache.flink.table.annotation.FunctionHint;
import org.apache.flink.table.annotation.StateHint;
import org.apache.flink.table.functions.ProcessTableFunction;
import org.apache.flink.types.Row;

/**
 * Tracks per-session state in clickstream events and enriches each
 * incoming event with context information about the session it is
 * a part of.
 *
 * For each click event, this function:
 * - Looks up session state based on the partition key (the session id)
 * - Enriches the event with:
 *   - session_duration_so_far: milliseconds since session started
 *   - event_count_in_session: number of events seen in this session so far
 *   - event_type_counts: map of event types to their counts in this session
 *
 * Sessions are cleared after 30 minutes of inactivity.
 *
 * Unlike standard Flink SQL session windows (which are fixed-gap and only produce
 * output when the window closes), this PTF enriches every event with running session
 * context as it arrives - something no declarative SQL construct can express.
 *
 * Usage examples:
 *   SELECT
 *       *
 *   FROM
 *       SessionEnricher (
 *           input => TABLE clickstream_events
 *           PARTITION BY session_id
 *       )
 *
 *
 *   SELECT
 *       *
 *   FROM
 *       SessionEnricher (
 *           input => TABLE clickstream_events
 *           PARTITION BY session_id,
 *           event_type_field => 'action'
 *       )
 *
 * Output schema: input columns plus:
 * - session_duration_so_far: BIGINT (milliseconds since session start)
 * - event_count_in_session: INT (number of events in this session)
 * - event_type_counts: MAP<STRING, INT> (count of each event type in this session)
 */
@FunctionHint(output = @DataTypeHint(
    "ROW<" +
        "sessionid STRING, " +
        "eventid STRING, " +
        "type STRING, " +
        "context ROW<" +
            "device ROW<type STRING, os STRING, resolution STRING>, " +
            "browser ROW<name STRING, version STRING, useragent STRING, enabled ROW<cookies BOOLEAN, javascript BOOLEAN>>, " +
            "ipaddress STRING, " +
            "donottrack BOOLEAN" +
        ">, " +
        "referrer STRING, " +
        "customer ROW<id STRING, name STRING, emails ARRAY<STRING>>, " +
        "url STRING, " +
        "product STRING, " +
        "`timestamp` STRING, " +
        "session_duration_so_far BIGINT, " +
        "event_count_in_session INT, " +
        "event_type_counts MAP<STRING, INT>" +
    ">"
))
public class SessionEnricher extends ProcessTableFunction<Row> {

    public void eval(Context ctx,
        @StateHint(ttl = "30 min") SessionState sessionState,
        @ArgumentHint({ SET_SEMANTIC_TABLE, REQUIRE_ON_TIME }) Row input,
        @ArgumentHint(value = SCALAR, isOptional = true) String eventTypeField)
    {
        // get click event time
        long eventTimeMillis = ctx.timeContext(Long.class).time();

        // initialize state if this is the first event in the session
        if (sessionState.sessionStartTime == null) {
            sessionState.sessionStartTime = eventTimeMillis;
            sessionState.eventCount = 0;
            sessionState.eventTypeCounts = new HashMap<>();
        }

        // get click type
        String fieldName = (eventTypeField != null) ? eventTypeField : DEFAULT_EVENT_TYPE_FIELD;
        String eventType = null;
        try {
            eventType = (String) input.getField(fieldName);
        }
        catch (Exception e) {
            eventType = "UNKNOWN";
        }

        // update session state
        sessionState.eventCount++;
        if (eventType != null) {
            sessionState.eventTypeCounts.put(
                eventType,
                sessionState.eventTypeCounts.getOrDefault(eventType, 0) + 1
            );
        }

        // calculate duration
        long sessionDuration = eventTimeMillis - sessionState.sessionStartTime;

        // emit enriched row - all input fields and three new enrichment fields
        collect(Row.of(
            input.getField("sessionid"),
            input.getField("eventid"),
            input.getField("type"),
            input.getField("context"),
            input.getField("referrer"),
            input.getField("customer"),
            input.getField("url"),
            input.getField("product"),
            input.getField("timestamp"),
            sessionDuration,
            sessionState.eventCount,
            sessionState.eventTypeCounts
        ));
    }


    // -------

    public static class SessionState {
        /** Timestamp for the first event in the session. */
        public Long sessionStartTime;

        /** Number of events in this session. */
        public Integer eventCount;

        /** Count of events by type in this session. */
        public Map<String, Integer> eventTypeCounts;
    }


    /** Default field name for click type if not specified. */
    private static final String DEFAULT_EVENT_TYPE_FIELD = "type";
}
