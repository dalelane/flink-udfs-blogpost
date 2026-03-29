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
import static org.apache.flink.table.annotation.ArgumentTrait.SET_SEMANTIC_TABLE;

import java.time.Instant;

import org.apache.flink.table.annotation.ArgumentHint;
import org.apache.flink.table.annotation.StateHint;
import org.apache.flink.table.functions.ProcessTableFunction;
import org.apache.flink.types.Row;

/**
 * Debounces sensor reading events by sensor ID, emitting an event only after 10 seconds
 * of inactivity (no new events for that sensor).
 *
 * This is useful for:
 * - Filtering out rapid duplicate sensor readings
 * - Implementing "wait for quiet period" logic
 * - Reducing event noise in high-frequency sensor streams
 * - Ensuring only the latest reading in a burst is processed
 *
 * Usage example:
 *   SELECT
 *       *
 *   FROM
 *       Debounce (
 *           input => TABLE sensor_readings
 *           PARTITION BY sensorid,
 *           on_time => DESCRIPTOR(event_time)
 *       )
 * Input schema:  sensorid STRING, reading BIGINT, event_time TIMESTAMP_LTZ(3)
 * Output schema: sensorid STRING, reading BIGINT, event_time TIMESTAMP_LTZ(3)
 */
public class Debounce extends ProcessTableFunction<Debounce.DebouncedEvent> {

    /** Timer duration */
    private static final long DEBOUNCE_DURATION_MS = 10000L;

    /** Timer name */
    private static final String DEBOUNCE_TIMER = "debounce_timer";


    public void eval(Context ctx,
        @StateHint DebounceState state,
        @ArgumentHint({ SET_SEMANTIC_TABLE, REQUIRE_ON_TIME }) Row input)
    {
        // Store the current event (replacing any previous pending event)
        state.sensorid = (String) input.getField(0);
        state.reading = (Long) input.getField(1);
        state.eventTime = (Instant) input.getField(2);

        // Register or reset the timer to fire 10 seconds after this event
        // If a timer already exists with this name, this will replace it
        TimeContext<Long> timeCtx = ctx.timeContext(Long.class);
        long timerTime = timeCtx.time() + DEBOUNCE_DURATION_MS;
        timeCtx.registerOnTime(DEBOUNCE_TIMER, timerTime);
    }


    public void onTimer(OnTimerContext onTimerCtx, DebounceState state) {
        // Emit the pending event
        collect(new DebouncedEvent(state.sensorid, state.reading, state.eventTime));

        // Clear the state after emitting
        state.sensorid = null;
        state.reading = null;
        state.eventTime = null;
    }


    // -------

    public static class DebounceState {
        public String sensorid;
        public Long reading;
        public Instant eventTime;
    }

    public static class DebouncedEvent {
        public String sensorid;
        public Long reading;
        public Instant event_time;

        public DebouncedEvent() {}

        public DebouncedEvent(String sensorid, Long reading, Instant event_time) {
            this.sensorid = sensorid;
            this.reading = reading;
            this.event_time = event_time;
        }
    }
}
