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

package org.apache.dolphinscheduler.ai.seatunnel.lineage;

/**
 * A source object written to a sink object by a job.
 *
 * @param stale      the source object comes from an earlier refresh, its regular expression could not be expanded now
 * @param unexpanded the source is a regular expression which could never be expanded, the object is the rule
 */
public record Relation(LineageSide source, LineageSide sink, boolean stale, boolean unexpanded) {
}
