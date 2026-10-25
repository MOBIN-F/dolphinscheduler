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
 * The consumer group lag of a Kafka source of a SeaTunnel task.
 */
@Data
public class KafkaLagVO {

    public static final String OK = "OK";
    /** the group committed no offset for the topics, e.g. the job never ran or did not finish a checkpoint */
    public static final String NOT_COMMITTED = "NOT_COMMITTED";
    /** the group, the topics or the brokers are parameters of the task */
    public static final String UNKNOWN = "UNKNOWN";
    public static final String ERROR = "ERROR";

    private long taskCode;
    private String taskName;
    private long projectCode;
    private String projectName;
    private Long workflowCode;

    /**
     * The state of the last run of the task, e.g. RUNNING_EXECUTION, null when it never ran
     */
    private String lastRunState;
    private Date lastRunStartTime;

    private String connKey;
    private String address;
    private String consumerGroup;

    /**
     * The topics, e.g. orders or logs-.* (pattern)
     */
    private String topics;

    private Long totalLag;

    /**
     * The total lag minus the one of the previous sample, null without a previous sample
     */
    private Long lagChange;

    /**
     * Messages per second committed by the group since the previous sample, null without a previous sample
     */
    private Double consumeRate;

    private int partitions;
    private int committedPartitions;
    private List<PartitionLag> partitionLags = new ArrayList<>();

    /**
     * OK, NOT_COMMITTED, UNKNOWN or ERROR
     */
    private String status;
    private String message;
    private long sampledAt;

    @Data
    public static class PartitionLag {

        private String topic;
        private int partition;
        private long endOffset;
        private Long committedOffset;
        private Long lag;
    }
}
