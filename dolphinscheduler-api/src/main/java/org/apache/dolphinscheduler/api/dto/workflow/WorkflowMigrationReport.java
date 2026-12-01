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

package org.apache.dolphinscheduler.api.dto.workflow;

import java.util.ArrayList;
import java.util.Date;
import java.util.List;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * What moving workflows to another project does: what blocks it, what the user confirms, what is told. The codes of
 * the workflows and of their tasks are kept, the running jobs are not affected.
 */
@Data
public class WorkflowMigrationReport {

    private long sourceProjectCode;
    private String sourceProjectName;
    private long targetProjectCode;
    private String targetProjectName;

    /** Why the workflows can not move, empty when they can */
    private List<Blocker> blockers = new ArrayList<>();

    private List<WorkflowItem> workflows = new ArrayList<>();
    private int taskCount;
    /** The ended instances, moved with the workflows */
    private int endedInstanceCount;
    /** The running instances, kept in the source project until they end */
    private List<InstanceItem> runningInstances = new ArrayList<>();

    /** The project parameters the tasks use which the target project does not have, copied when asked */
    private List<ParameterItem> missingParameters = new ArrayList<>();
    /** The project parameters the tasks use which have another value in the target project, not changed */
    private List<ParameterItem> differentParameters = new ArrayList<>();
    /** The tasks using a task group of the source project: it still applies, it is not listed in the target one */
    private List<TaskGroupItem> sourceTaskGroups = new ArrayList<>();
    /** The DEPENDENT tasks depending on the workflows, their dependency is changed to the target project */
    private List<DependentItem> dependents = new ArrayList<>();

    public boolean isMigratable() {
        return blockers.isEmpty();
    }

    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    public static class Blocker {

        /** NOT_IN_SOURCE_PROJECT, NAME_EXISTS, SAME_PROJECT, EMPTY */
        private String type;
        private String detail;
    }

    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    public static class WorkflowItem {

        private long code;
        private String name;
        private String releaseState;
        /** The schedule is online: it is registered again in the target project */
        private boolean scheduleOnline;
    }

    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    public static class InstanceItem {

        private int id;
        private String name;
        private String state;
        private long workflowCode;
        private Date startTime;
    }

    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    public static class ParameterItem {

        private String name;
        private String dataType;
        private String sourceValue;
        private String targetValue;
    }

    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    public static class TaskGroupItem {

        private long taskCode;
        private String taskName;
        private int taskGroupId;
        private String taskGroupName;
    }

    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    public static class DependentItem {

        private long projectCode;
        private String projectName;
        private long taskCode;
        private String taskName;
        /** The workflow depended on */
        private long workflowCode;
    }
}
