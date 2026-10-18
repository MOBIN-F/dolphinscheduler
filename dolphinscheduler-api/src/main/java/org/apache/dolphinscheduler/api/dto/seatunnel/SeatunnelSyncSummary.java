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

import java.util.ArrayList;
import java.util.Date;
import java.util.List;

import lombok.Data;

/**
 * The statistics of the synchronization relations matching the filters.
 */
@Data
public class SeatunnelSyncSummary {

    private int taskCount;

    private int onlineTaskCount;

    private int sourceObjectCount;

    private int sinkObjectCount;

    private int instanceCount;

    /**
     * The tasks changed since their last refresh.
     */
    private int outdatedTaskCount;

    /**
     * The tasks whose last refresh failed or was partial.
     */
    private int problemTaskCount;

    private Date lastRefreshTime;

    private List<InstanceStat> instances = new ArrayList<>();

    private List<ObjectStat> topObjects = new ArrayList<>();

    /**
     * A data source instance: what the tasks read from it and write to it.
     */
    @Data
    public static class InstanceStat {

        private String category;

        private String address;

        private String connKey;

        private int taskCount;

        private int sourceObjectCount;

        private int sinkObjectCount;
    }

    /**
     * A table or topic and the number of tasks reading or writing it.
     */
    @Data
    public static class ObjectStat {

        private String category;

        private String address;

        private String database;

        private String object;

        private int taskCount;
    }
}
