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

package org.apache.dolphinscheduler.dao.mapper;

import org.apache.dolphinscheduler.dao.entity.WorkflowInstance;

import org.apache.ibatis.annotations.Param;

import java.util.Collection;
import java.util.List;

/**
 * Moves workflows with their tasks, versions and history to another project: only the project codes change, the
 * codes, the versions and the release states are kept, so that the running jobs are not affected.
 */
public interface WorkflowMigrationMapper {

    /**
     * Locks the workflows until the end of the transaction: they are not edited or released while they move.
     */
    List<Long> lockWorkflowDefinitions(@Param("codes") Collection<Long> codes);

    /**
     * @return the tasks of the workflows, in the current version and in all the former ones
     */
    List<Long> queryTaskCodesOfWorkflows(@Param("codes") Collection<Long> codes);

    int moveWorkflowDefinitions(@Param("codes") Collection<Long> codes, @Param("from") long from,
                                @Param("to") long to);

    int moveWorkflowDefinitionLogs(@Param("codes") Collection<Long> codes, @Param("from") long from,
                                   @Param("to") long to);

    int moveWorkflowTaskRelations(@Param("codes") Collection<Long> codes, @Param("from") long from,
                                  @Param("to") long to);

    int moveWorkflowTaskRelationLogs(@Param("codes") Collection<Long> codes, @Param("from") long from,
                                     @Param("to") long to);

    int moveTaskDefinitions(@Param("taskCodes") Collection<Long> taskCodes, @Param("from") long from,
                            @Param("to") long to);

    int moveTaskDefinitionLogs(@Param("taskCodes") Collection<Long> taskCodes, @Param("from") long from,
                               @Param("to") long to);

    /**
     * The lineage of the DEPENDENT tasks of the workflows, its dept_project_code is the project of the task
     */
    int moveLineage(@Param("codes") Collection<Long> codes, @Param("from") long from, @Param("to") long to);

    int moveAiConversations(@Param("taskCodes") Collection<Long> taskCodes, @Param("from") long from,
                            @Param("to") long to);

    int moveSeatunnelSyncTasks(@Param("taskCodes") Collection<Long> taskCodes, @Param("from") long from,
                               @Param("to") long to);

    int moveSeatunnelSyncRelations(@Param("taskCodes") Collection<Long> taskCodes, @Param("from") long from,
                                   @Param("to") long to);

    /**
     * The ended instances of the workflows to the project: the running ones are written back by the master with
     * their project, they are moved when they end.
     */
    int moveEndedWorkflowInstances(@Param("codes") Collection<Long> codes, @Param("to") long to,
                                   @Param("endedStates") Collection<Integer> endedStates);

    /**
     * The task instances of the instances of the workflows which are in the project
     */
    int moveTaskInstances(@Param("codes") Collection<Long> codes, @Param("to") long to);

    /**
     * The alerts of the instances of the workflows which are in the project
     */
    int moveAlerts(@Param("codes") Collection<Long> codes, @Param("to") long to);

    int countEndedInstancesInOtherProject(@Param("codes") Collection<Long> codes, @Param("to") long to,
                                          @Param("endedStates") Collection<Integer> endedStates);

    /**
     * @return the instances of the workflows which have not ended, in another project than the given one
     */
    List<WorkflowInstance> queryRunningInstancesInOtherProject(@Param("codes") Collection<Long> codes,
                                                               @Param("to") long to,
                                                               @Param("endedStates") Collection<Integer> endedStates);

    /**
     * @return the workflows with instances in another project than the workflow, e.g. the instances which were
     *         running when the workflow moved; read once when the api server starts
     */
    List<Long> queryWorkflowCodesWithInstancesInOtherProject();

    int updateTaskDefinitionParams(@Param("id") int id, @Param("taskParams") String taskParams);

    int updateTaskDefinitionLogParams(@Param("id") int id, @Param("taskParams") String taskParams);
}
