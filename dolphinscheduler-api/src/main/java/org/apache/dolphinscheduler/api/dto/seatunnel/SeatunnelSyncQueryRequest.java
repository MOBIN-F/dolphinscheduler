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

package org.apache.dolphinscheduler.api.dto.seatunnel;

import java.util.List;

import lombok.Data;

/**
 * The filters of the synchronization relations, see {@code SeatunnelSyncQuery}.
 */
@Data
public class SeatunnelSyncQueryRequest {

    /**
     * SOURCE, SINK, or empty for either side.
     */
    private String direction;

    private List<String> categories;

    private String address;

    private String connKey;

    private String keyword;

    private Long projectCode;

    /**
     * 0 offline, 1 online.
     */
    private Integer releaseState;

    private String mode;

    private Integer stale;

    /**
     * Merge the objects expanded from the same regular expression of a task into one row.
     */
    private boolean fold;
}
