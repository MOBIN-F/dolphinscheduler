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

package org.apache.dolphinscheduler.api.service;

import org.apache.dolphinscheduler.api.dto.workflow.WorkflowMigrationReport;
import org.apache.dolphinscheduler.api.dto.workflow.WorkflowMigrationResult;
import org.apache.dolphinscheduler.dao.entity.User;

import java.util.List;

/**
 * Moves workflows with their tasks, versions, schedules and history to another project. The codes and the versions
 * are kept: the running jobs go on, e.g. a SeaTunnel streaming job keeps its job and its Kafka consumer group.
 */
public interface WorkflowMigrationService {

    /**
     * @return what moving the workflows does, nothing is changed
     */
    WorkflowMigrationReport check(User loginUser, long projectCode, List<Long> workflowCodes, long targetProjectCode);

    /**
     * Moves the workflows, refused when the check has blockers
     *
     * @param copyProjectParameters copy the project parameters the tasks use which the target project does not have
     */
    WorkflowMigrationResult migrate(User loginUser, long projectCode, List<Long> workflowCodes,
                                    long targetProjectCode, boolean copyProjectParameters);
}
