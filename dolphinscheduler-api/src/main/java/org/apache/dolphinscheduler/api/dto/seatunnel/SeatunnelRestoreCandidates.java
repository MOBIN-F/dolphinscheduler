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
 * The jobs of the last "stop all with savepoint" of the SeaTunnel cluster, and whether their DolphinScheduler tasks
 * can be restored from the savepoints
 */
@Data
public class SeatunnelRestoreCandidates {

    /**
     * Null when the cluster was never stopped with "stop all with savepoint"
     */
    private Integer batchId;

    private Date batchTime;

    private String operatorName;

    private List<Item> items = new ArrayList<>();

    public enum Status {
        /**
         * Its workflow instance can be recovered, restoring the savepoint
         */
        RESTORABLE,
        /**
         * Its DolphinScheduler task did not stop with the savepoint yet, or the savepoint failed
         */
        SAVEPOINT_PENDING,
        /**
         * The job was not submitted by DolphinScheduler, restore it by hand
         */
        NOT_DS_JOB,
        /**
         * The savepoint was restored already
         */
        USED,
        /**
         * The task runs again
         */
        RUNNING,
        /**
         * The workflow instance is neither stopped nor paused
         */
        NOT_STOPPED
    }

    @Data
    public static class Item {

        private String jobId;

        private String jobName;

        private Status status;

        private String message;

        private Integer taskInstanceId;

        private String taskName;

        private Integer workflowInstanceId;

        private String workflowInstanceName;

        private String workflowInstanceState;

        private Long projectCode;

        private String projectName;

        /**
         * When the task stopped with the savepoint
         */
        private Date savepointTime;

        /**
         * host:port of the DolphinScheduler worker of the task instance
         */
        private String workerHost;

        /**
         * The nodes of the cluster which ran the tasks of the job when it was stopped, host:port; empty when not
         * known, e.g. a batch recorded before
         */
        private List<String> engineNodes = new ArrayList<>();
    }
}
