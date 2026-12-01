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
 * The offsets a consumer group starts from with a start position
 */
@Data
public class KafkaStartPlanVO {

    private long taskCode;
    private String consumerGroup;
    /** LATEST, EARLIEST or TIMESTAMP */
    private String kind;
    private Long timestamp;
    /** the messages not read by the job */
    private long skipped;
    /** the messages read again by the job */
    private long reread;
    /** the messages the job reads when it starts */
    private long pending;
    /** whether the offsets were committed, false for a preview */
    private boolean applied;
    private List<Partition> partitions;

    @Data
    public static class Partition {

        private String topic;
        private int partition;
        private Long committed;
        private long target;
        private long earliest;
        private long end;
    }
}
