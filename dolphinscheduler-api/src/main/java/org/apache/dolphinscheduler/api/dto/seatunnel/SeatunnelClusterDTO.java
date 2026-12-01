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
import java.util.List;
import java.util.Map;

import lombok.Data;

/**
 * The health of the SeaTunnel Zeta cluster, from its REST API.
 */
@Data
public class SeatunnelClusterDTO {

    /**
     * Whether the REST addresses of the cluster are known: ai.seatunnel.rest-urls or ai.seatunnel.home
     */
    private boolean configured;

    /**
     * Why the cluster could not be asked, null when it answered
     */
    private String message;

    /**
     * The REST address that answered
     */
    private String answeredBy;

    /**
     * host:port of the active master
     */
    private String activeMaster;

    /**
     * Whether the roles of the nodes come from the ports of hazelcast-master.yaml and hazelcast-worker.yaml
     */
    private boolean rolesFromConfig;

    /**
     * When the cluster was asked, epoch millis
     */
    private long queriedAt;

    private Overview overview;

    private List<Endpoint> endpoints = new ArrayList<>();

    private List<Node> nodes = new ArrayList<>();

    private List<Job> runningJobs = new ArrayList<>();

    @Data
    public static class Overview {

        private String version;
        private Integer totalSlot;
        private Integer unassignedSlot;
        private Integer workers;
        private Integer runningJobs;
        private Integer pendingJobs;
        private Integer finishedJobs;
        private Integer failedJobs;
        private Integer cancelledJobs;
    }

    /**
     * A REST address of the cluster and whether it answers
     */
    @Data
    public static class Endpoint {

        private String url;
        private boolean reachable;
        private String error;
    }

    @Data
    public static class Node {

        public static final String MASTER = "MASTER";
        public static final String WORKER = "WORKER";
        public static final String UNKNOWN = "UNKNOWN";

        private String host;
        private Integer port;

        /**
         * MASTER, WORKER or UNKNOWN
         */
        private String role;

        /**
         * Whether it is the active master
         */
        private boolean active;

        /**
         * false: a node of hazelcast-client.yaml that is not a member of the cluster
         */
        private boolean online;

        private Integer processors;

        /**
         * The CPU load of the node process and of its machine, 0 - 100
         */
        private Double processCpuLoad;
        private Double systemCpuLoad;

        /**
         * The heap used of the max heap, 0 - 100
         */
        private Double heapUsage;
        private String heapUsed;
        private String heapMax;
        private String physicalMemoryTotal;
        private String physicalMemoryFree;
        private Integer threads;

        /**
         * Every metric of /system-monitoring-information
         */
        private Map<String, String> metrics;
    }

    @Data
    public static class Job {

        private String jobId;
        private String jobName;
        private String jobStatus;
        private String createTime;
        private String startTime;
        private Long readCount;
        private Long writeCount;
        private Long committedCount;

        /**
         * The DolphinScheduler task instance of the job, found by the name of the job; null for a job of another
         * client
         */
        private Integer taskInstanceId;
        private String taskName;
        private Long taskCode;
        /**
         * host:port of the DolphinScheduler worker of the task instance, where the client of the job runs
         */
        private String workerHost;
        private Integer workflowInstanceId;
        private String workflowInstanceName;
        private Long workflowDefinitionCode;
        private Long projectCode;
        private String projectName;
        /**
         * The other running task instances of the same job name, e.g. of a worker that died; 0 normally
         */
        private int staleInstances;

        /**
         * The nodes of the cluster which run the tasks of the job
         */
        private List<EngineNode> engineNodes = new ArrayList<>();
        /**
         * Whether every node told its tasks: false when a REST address did not answer
         */
        private boolean engineNodesComplete = true;
    }

    /**
     * A node of the cluster which runs tasks of a job
     */
    @Data
    public static class EngineNode {

        private String host;
        /**
         * The hazelcast port of the node, null when the node is not known by its address
         */
        private Integer port;
        /**
         * MASTER, WORKER or UNKNOWN
         */
        private String role;
        /**
         * The task groups of the job running on the node
         */
        private int taskGroups;
    }
}
