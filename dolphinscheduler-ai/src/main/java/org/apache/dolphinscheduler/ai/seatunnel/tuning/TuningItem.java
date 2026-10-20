/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.dolphinscheduler.ai.seatunnel.tuning;

/**
 * An option of a generated config to change for the performance or the reliability of the job.
 *
 * @param location e.g. env, source.Kafka, sink.Jdbc
 * @param option   e.g. primary_keys
 * @param value    the value to set, in HOCON
 * @param reason   why, for the LLM and the user
 * @param required whether the job may fail or lose data without it, the others only make it faster
 */
public record TuningItem(String location, String option, String value, String reason, boolean required) {

    @Override
    public String toString() {
        return location + ": " + option + " = " + value + " (" + reason + ")";
    }
}
