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

package org.apache.dolphinscheduler.api.dto.log;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * The end of the log of a task instance, like tail -f.
 */
@Data
@NoArgsConstructor
@AllArgsConstructor
public class TaskLogTail {

    /**
     * The lines of the log read so far: the fromLine of the next request
     */
    private int lineNum;

    /**
     * The lines, separated by \r\n
     */
    private String message;

    /**
     * true: the message replaces the lines shown, e.g. the first request or the log got shorter (compacted)
     */
    private boolean reset;
}
