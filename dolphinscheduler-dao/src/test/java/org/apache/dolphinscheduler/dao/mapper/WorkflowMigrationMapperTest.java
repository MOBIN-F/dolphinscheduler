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

import org.apache.dolphinscheduler.dao.BaseDaoTest;
import org.apache.dolphinscheduler.dao.entity.WorkflowInstance;

import java.util.Date;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

import javax.sql.DataSource;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.JdbcTemplate;

public class WorkflowMigrationMapperTest extends BaseDaoTest {

    private static final long A = 100L;
    private static final long B = 200L;
    private static final long WORKFLOW = 1000L;
    private static final long OTHER_WORKFLOW = 2000L;
    /** In the current version, and only in the former one */
    private static final long TASK = 11L;
    private static final long OLD_TASK = 12L;
    private static final long OTHER_TASK = 21L;
    private static final List<Integer> ENDED = List.of(3, 5, 6, 7);

    @Autowired
    private WorkflowMigrationMapper mapper;

    @Autowired
    private DataSource dataSource;

    private JdbcTemplate jdbc;

    @BeforeEach
    public void setUp() {
        jdbc = new JdbcTemplate(dataSource);
        Date now = new Date();
        for (int version = 1; version <= 2; version++) {
            jdbc.update("insert into t_ds_workflow_definition_log (code, name, version, project_code, create_time) "
                    + "values (?, 'wf', ?, ?, ?)", WORKFLOW, version, A, now);
        }
        jdbc.update("insert into t_ds_workflow_definition (code, name, version, project_code, create_time) "
                + "values (?, 'wf', 2, ?, ?)", WORKFLOW, A, now);
        jdbc.update("insert into t_ds_workflow_definition (code, name, version, project_code, create_time) "
                + "values (?, 'other', 1, ?, ?)", OTHER_WORKFLOW, A, now);
        jdbc.update("insert into t_ds_task_definition (code, name, version, project_code, task_type, create_time) "
                + "values (?, 't', 1, ?, 'SHELL', ?)", TASK, A, now);
        jdbc.update("insert into t_ds_task_definition (code, name, version, project_code, task_type, create_time) "
                + "values (?, 'o', 1, ?, 'SHELL', ?)", OTHER_TASK, A, now);
        for (long task : new long[]{TASK, OLD_TASK, OTHER_TASK}) {
            jdbc.update("insert into t_ds_task_definition_log (code, name, version, project_code, task_type, "
                    + "create_time) values (?, 't', 1, ?, 'SHELL', ?)", task, A, now);
        }
        jdbc.update("insert into t_ds_workflow_task_relation (project_code, workflow_definition_code, "
                + "workflow_definition_version, pre_task_code, pre_task_version, post_task_code, post_task_version, "
                + "create_time) values (?, ?, 2, 0, 0, ?, 1, ?)", A, WORKFLOW, TASK, now);
        jdbc.update("insert into t_ds_workflow_task_relation_log (project_code, workflow_definition_code, "
                + "workflow_definition_version, pre_task_code, pre_task_version, post_task_code, post_task_version, "
                + "create_time) values (?, ?, 1, ?, 1, ?, 1, ?)", A, WORKFLOW, OLD_TASK, TASK, now);
        jdbc.update("insert into t_ds_workflow_task_relation (project_code, workflow_definition_code, "
                + "workflow_definition_version, pre_task_code, pre_task_version, post_task_code, post_task_version, "
                + "create_time) values (?, ?, 1, 0, 0, ?, 1, ?)", A, OTHER_WORKFLOW, OTHER_TASK, now);
        // an ended instance and a running one
        jdbc.update("insert into t_ds_workflow_instance (id, name, project_code, workflow_definition_code, "
                + "workflow_definition_version, state, executor_id) values (1, 'ended', ?, ?, 2, 7, 1)", A, WORKFLOW);
        jdbc.update("insert into t_ds_workflow_instance (id, name, project_code, workflow_definition_code, "
                + "workflow_definition_version, state, executor_id) values (2, 'running', ?, ?, 2, 1, 1)", A,
                WORKFLOW);
        jdbc.update("insert into t_ds_task_instance (id, name, task_type, task_code, project_code, "
                + "workflow_instance_id) values (1, 't', 'SHELL', ?, ?, 1)", TASK, A);
        jdbc.update("insert into t_ds_task_instance (id, name, task_type, task_code, project_code, "
                + "workflow_instance_id) values (2, 't', 'SHELL', ?, ?, 2)", TASK, A);
        jdbc.update("insert into t_ds_alert (id, title, project_code, workflow_definition_code, workflow_instance_id) "
                + "values (1, 'ended', ?, ?, 1)", A, WORKFLOW);
        jdbc.update("insert into t_ds_alert (id, title, project_code, workflow_definition_code, workflow_instance_id) "
                + "values (2, 'running', ?, ?, 2)", A, WORKFLOW);
        jdbc.update("insert into t_ds_workflow_task_lineage (workflow_definition_code, task_definition_code, "
                + "dept_project_code, dept_workflow_definition_code) values (?, ?, ?, 9)", WORKFLOW, TASK, A);
        jdbc.update("insert into t_ds_ai_conversation (task_code, project_code, assistant) values (?, ?, 'seatunnel')",
                TASK, A);
        jdbc.update("insert into t_ds_seatunnel_sync_task (task_code, project_code) values (?, ?)", TASK, A);
        jdbc.update("insert into t_ds_seatunnel_sync_relation (task_code, project_code) values (?, ?)", TASK, A);
    }

    private long project(String table, String where) {
        return jdbc.queryForObject("select project_code from " + table + " where " + where, Long.class);
    }

    @Test
    public void testMoveWorkflowWithItsTasksAndHistory() {
        List<Long> codes = List.of(WORKFLOW);
        Assertions.assertEquals(List.of(WORKFLOW), mapper.lockWorkflowDefinitions(codes));
        // the tasks of all the versions
        Set<Long> tasks = Set.copyOf(mapper.queryTaskCodesOfWorkflows(codes));
        Assertions.assertEquals(Set.of(TASK, OLD_TASK), tasks);

        Assertions.assertEquals(1, mapper.moveWorkflowDefinitions(codes, A, B));
        Assertions.assertEquals(2, mapper.moveWorkflowDefinitionLogs(codes, A, B));
        Assertions.assertEquals(1, mapper.moveWorkflowTaskRelations(codes, A, B));
        Assertions.assertEquals(1, mapper.moveWorkflowTaskRelationLogs(codes, A, B));
        Assertions.assertEquals(1, mapper.moveTaskDefinitions(tasks, A, B));
        Assertions.assertEquals(2, mapper.moveTaskDefinitionLogs(tasks, A, B));
        Assertions.assertEquals(1, mapper.moveLineage(codes, A, B));
        Assertions.assertEquals(1, mapper.moveAiConversations(tasks, A, B));
        Assertions.assertEquals(1, mapper.moveSeatunnelSyncTasks(tasks, A, B));
        Assertions.assertEquals(1, mapper.moveSeatunnelSyncRelations(tasks, A, B));
        // the ended instance only, with its task instances and alerts
        Assertions.assertEquals(1, mapper.countEndedInstancesInOtherProject(codes, B, ENDED));
        Assertions.assertEquals(1, mapper.moveEndedWorkflowInstances(codes, B, ENDED));
        Assertions.assertEquals(1, mapper.moveTaskInstances(codes, B));
        Assertions.assertEquals(1, mapper.moveAlerts(codes, B));

        Assertions.assertEquals(B, project("t_ds_workflow_definition", "code = " + WORKFLOW));
        Assertions.assertEquals(B, project("t_ds_task_definition_log", "code = " + OLD_TASK));
        Assertions.assertEquals(B, project("t_ds_workflow_instance", "id = 1"));
        Assertions.assertEquals(B, project("t_ds_task_instance", "id = 1"));
        Assertions.assertEquals(B, project("t_ds_alert", "id = 1"));
        // the running instance is moved when it ends
        Assertions.assertEquals(A, project("t_ds_workflow_instance", "id = 2"));
        Assertions.assertEquals(A, project("t_ds_task_instance", "id = 2"));
        Assertions.assertEquals(A, project("t_ds_alert", "id = 2"));
        List<WorkflowInstance> running = mapper.queryRunningInstancesInOtherProject(codes, B, ENDED);
        Assertions.assertEquals(List.of(2), running.stream().map(WorkflowInstance::getId)
                .collect(Collectors.toList()));
        Assertions.assertEquals(List.of(WORKFLOW), mapper.queryWorkflowCodesWithInstancesInOtherProject());
        // the other workflow of the project is not touched
        Assertions.assertEquals(A, project("t_ds_workflow_definition", "code = " + OTHER_WORKFLOW));
        Assertions.assertEquals(A, project("t_ds_task_definition", "code = " + OTHER_TASK));
        Assertions.assertEquals(A, project("t_ds_workflow_task_relation", "workflow_definition_code = "
                + OTHER_WORKFLOW));

        // the running instance ends
        jdbc.update("update t_ds_workflow_instance set state = 7 where id = 2");
        Assertions.assertEquals(1, mapper.moveEndedWorkflowInstances(codes, B, ENDED));
        Assertions.assertEquals(1, mapper.moveTaskInstances(codes, B));
        Assertions.assertEquals(1, mapper.moveAlerts(codes, B));
        Assertions.assertEquals(List.of(), mapper.queryWorkflowCodesWithInstancesInOtherProject());
    }

    @Test
    public void testUpdateTaskParams() {
        int id = jdbc.queryForObject("select id from t_ds_task_definition where code = " + TASK, Integer.class);
        Assertions.assertEquals(1, mapper.updateTaskDefinitionParams(id, "{\"a\":1}"));
        Assertions.assertEquals("{\"a\":1}",
                jdbc.queryForObject("select task_params from t_ds_task_definition where id = " + id, String.class));
        int logId = jdbc.queryForObject("select id from t_ds_task_definition_log where code = " + TASK,
                Integer.class);
        Assertions.assertEquals(1, mapper.updateTaskDefinitionLogParams(logId, "{\"b\":2}"));
    }
}
