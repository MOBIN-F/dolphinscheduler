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
 * The start position of a Kafka source of a SeaTunnel task: the committed offsets of its consumer group
 */
@Data
public class KafkaStartStatusVO {

    private long taskCode;
    private String taskName;
    /** the index of the Kafka source in the config, 0 for the first one */
    private int sourceIndex;
    private String consumerGroup;
    private String topics;
    private String connKey;
    private String startMode;
    /** whether the job starts from the committed offsets of its group */
    private boolean fromGroupOffsets;
    /** why the start position can not be set, null when it can */
    private String problem;
    /** whether the last run of the task has not ended: the offsets can not be set */
    private boolean running;
    private String lastRunState;
    /** whether the group committed an offset for every partition; else the job fails at its start */
    private boolean initialized;
    /** whether a committed offset is out of the messages kept by the topic; the job fails at its start */
    private boolean expired;
    private Long totalLag;
    /** the time of the earliest message kept by the topics, epoch milliseconds */
    private Long earliestTime;
    private List<String> missingTopics;
    private List<Partition> partitions;
    /** why the offsets could not be read, null when they were */
    private String error;

    @Data
    public static class Partition {

        private String topic;
        private int partition;
        private long earliest;
        private long end;
        private Long committed;
        private Long lag;
        private Long earliestTime;
        private boolean expired;
    }
}
