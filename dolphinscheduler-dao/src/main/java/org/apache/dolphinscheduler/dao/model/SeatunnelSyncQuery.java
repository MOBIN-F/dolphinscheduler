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

package org.apache.dolphinscheduler.dao.model;

import java.util.List;

import lombok.Builder;
import lombok.Data;

/**
 * The filters of the synchronization relations.
 */
@Data
@Builder
public class SeatunnelSyncQuery {

    public static final String SOURCE = "SOURCE";
    public static final String SINK = "SINK";

    /**
     * The visible projects, null for all (administrator).
     */
    private List<Long> projectCodes;

    /**
     * SOURCE, SINK, or null for either side.
     */
    private String direction;

    private List<String> categories;

    private String address;

    private String connKey;

    /**
     * Matched against the database and the object, e.g. %order%.
     */
    private String keywordPattern;

    private Long projectCode;

    /**
     * 0 offline, 1 online, null for all.
     */
    private Integer releaseState;

    /**
     * LITERAL, REGEX, SQL, PARAM or UNKNOWN of the source.
     */
    private String mode;

    /**
     * 0, 1 or 2, see SeatunnelSyncRelation.
     */
    private Integer stale;
}
