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

package org.apache.dolphinscheduler.api.dto.ai;

import org.apache.dolphinscheduler.api.dto.seatunnel.ConnectionContextRequest;

import lombok.Data;

/**
 * The fields of a SeaTunnel config from the sources to the sinks, with the selected source and sink objects.
 */
@Data
public class SeatunnelLineageRequest {

    private long projectCode;

    private Long taskCode;

    private String script;

    /**
     * The source and the sink selected in the assistant, with the structures of their objects
     */
    private ConnectionContextRequest connections;
}
