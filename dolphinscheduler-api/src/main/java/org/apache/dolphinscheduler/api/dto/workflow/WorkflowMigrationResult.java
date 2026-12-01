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
import java.util.List;

import lombok.Data;

/**
 * The workflows moved to another project
 */
@Data
public class WorkflowMigrationResult {

    private int workflowCount;
    private int taskCount;
    private int endedInstanceCount;
    /** Kept in the source project until they end, then moved */
    private List<WorkflowMigrationReport.InstanceItem> runningInstances = new ArrayList<>();
    private int dependentCount;
    private List<String> copiedParameters = new ArrayList<>();
    private int rescheduledCount;
    /** The schedules which could not be registered again: put them offline and online */
    private List<String> scheduleErrors = new ArrayList<>();
}
