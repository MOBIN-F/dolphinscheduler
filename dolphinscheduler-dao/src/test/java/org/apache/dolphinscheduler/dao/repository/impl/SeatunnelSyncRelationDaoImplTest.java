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

package org.apache.dolphinscheduler.dao.repository.impl;

import static org.junit.jupiter.api.Assertions.assertEquals;

import org.apache.dolphinscheduler.common.enums.ReleaseState;
import org.apache.dolphinscheduler.dao.BaseDaoTest;
import org.apache.dolphinscheduler.dao.entity.Project;
import org.apache.dolphinscheduler.dao.entity.SeatunnelSyncRelation;
import org.apache.dolphinscheduler.dao.entity.SeatunnelSyncTask;
import org.apache.dolphinscheduler.dao.entity.TaskDefinition;
import org.apache.dolphinscheduler.dao.entity.TaskInstance;
import org.apache.dolphinscheduler.dao.entity.WorkflowDefinition;
import org.apache.dolphinscheduler.dao.mapper.ProjectMapper;
import org.apache.dolphinscheduler.dao.mapper.TaskDefinitionMapper;
import org.apache.dolphinscheduler.dao.mapper.TaskInstanceMapper;
import org.apache.dolphinscheduler.dao.mapper.WorkflowDefinitionMapper;
import org.apache.dolphinscheduler.dao.model.SeatunnelSyncQuery;
import org.apache.dolphinscheduler.dao.model.SeatunnelSyncRelationRow;
import org.apache.dolphinscheduler.dao.model.SeatunnelTaskRunStat;
import org.apache.dolphinscheduler.dao.repository.SeatunnelSyncRelationDao;
import org.apache.dolphinscheduler.dao.repository.SeatunnelSyncTaskDao;
import org.apache.dolphinscheduler.plugin.task.api.enums.TaskExecutionStatus;

import java.util.Arrays;
import java.util.Collections;
import java.util.Date;
import java.util.List;
import java.util.stream.Collectors;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;

import com.baomidou.mybatisplus.core.metadata.IPage;

class SeatunnelSyncRelationDaoImplTest extends BaseDaoTest {

    @Autowired
    private SeatunnelSyncRelationDao relationDao;

    @Autowired
    private SeatunnelSyncTaskDao taskDao;

    @Autowired
    private TaskDefinitionMapper taskDefinitionMapper;

    @Autowired
    private WorkflowDefinitionMapper workflowDefinitionMapper;

    @Autowired
    private ProjectMapper projectMapper;

    @Autowired
    private TaskInstanceMapper taskInstanceMapper;

    private void task(long code, long projectCode, String name) {
        TaskDefinition task = new TaskDefinition();
        task.setCode(code);
        task.setName(name);
        task.setVersion(2);
        task.setProjectCode(projectCode);
        task.setTaskType("SEATUNNEL");
        task.setTaskParams("{}");
        task.setUserId(1);
        task.setCreateTime(new Date());
        task.setUpdateTime(new Date());
        taskDefinitionMapper.insert(task);
    }

    private SeatunnelSyncRelation relation(long taskCode, long projectCode, String sourceCategory, String address,
                                           String object, String sinkObject) {
        return SeatunnelSyncRelation.builder().taskCode(taskCode).projectCode(projectCode).workflowCode(100L)
                .sourceCategory(sourceCategory).sourcePlugin("Kafka").sourceAddress(address)
                .sourceObjectName(object).sourceRule("topic = " + object).sourceMode("LITERAL")
                .sinkCategory("MYSQL").sinkPlugin("Jdbc").sinkAddress("m1:3306").sinkDatabaseName("ods")
                .sinkObjectName(sinkObject).sinkRule("table = ${table_name}").sinkMode("LITERAL")
                .stale(SeatunnelSyncRelation.FRESH).createTime(new Date()).build();
    }

    @Test
    void testReplaceAndQueryRelations() {
        Project project = Project.builder().code(1L).name("shop").userId(1).createTime(new Date())
                .updateTime(new Date()).build();
        projectMapper.insert(project);
        WorkflowDefinition workflow = new WorkflowDefinition();
        workflow.setCode(100L);
        workflow.setName("orders sync");
        workflow.setProjectCode(1L);
        workflow.setVersion(1);
        workflow.setReleaseState(ReleaseState.ONLINE);
        workflow.setUserId(1);
        workflow.setCreateTime(new Date());
        workflow.setUpdateTime(new Date());
        workflowDefinitionMapper.insert(workflow);
        task(10L, 1L, "kafka_to_mysql");
        task(20L, 2L, "other_project");

        relationDao.replace(10L, Arrays.asList(relation(10L, 1L, "KAFKA", "b1:9092", "orders", "orders"),
                relation(10L, 1L, "KAFKA", "b1:9092", "refunds", "refunds")));
        SeatunnelSyncRelation otherProject = relation(20L, 2L, "MYSQL", "db:3306", "users", "users");
        otherProject.setWorkflowCode(200L);
        relationDao.replace(20L, Collections.singletonList(otherProject));
        // A relation of a deleted task is not shown
        relationDao.replace(30L, Collections.singletonList(relation(30L, 1L, "KAFKA", "b1:9092", "gone", "gone")));
        taskDao.save(SeatunnelSyncTask.builder().taskCode(10L).projectCode(1L).taskVersion(1)
                .refreshStatus(SeatunnelSyncTask.OK).refreshTime(new Date()).build());
        taskDao.save(SeatunnelSyncTask.builder().taskCode(10L).projectCode(1L).taskVersion(2)
                .refreshStatus(SeatunnelSyncTask.PARTIAL).message("timeout").refreshTime(new Date()).build());

        IPage<SeatunnelSyncRelationRow> page = relationDao.queryRelations(SeatunnelSyncQuery.builder().build(), 1,
                10);
        assertEquals(3, page.getTotal());

        List<SeatunnelSyncRelationRow> kafka = relationDao.queryRelationList(SeatunnelSyncQuery.builder()
                .projectCodes(Collections.singletonList(1L)).direction(SeatunnelSyncQuery.SOURCE)
                .categories(Collections.singletonList("KAFKA")).address("b1:9092").keywordPattern("%ord%").build());
        assertEquals(1, kafka.size());
        SeatunnelSyncRelationRow row = kafka.get(0);
        assertEquals("orders", row.getSourceObjectName());
        assertEquals("kafka_to_mysql", row.getTaskName());
        assertEquals(2, row.getTaskVersion());
        assertEquals("orders sync", row.getWorkflowName());
        assertEquals(1, row.getReleaseState());
        assertEquals("shop", row.getProjectName());
        assertEquals("PARTIAL", row.getRefreshStatus());
        assertEquals(2, row.getRefreshTaskVersion());
        assertEquals("timeout", row.getRefreshMessage());

        // Either side: MYSQL is the sink of the Kafka relations and the source of the other one
        assertEquals(3, relationDao.queryRelationList(SeatunnelSyncQuery.builder()
                .categories(Collections.singletonList("MYSQL")).build()).size());
        assertEquals(1, relationDao.queryRelationList(SeatunnelSyncQuery.builder()
                .direction(SeatunnelSyncQuery.SOURCE).categories(Collections.singletonList("MYSQL")).build())
                .size());
        assertEquals(2, relationDao.queryRelationList(SeatunnelSyncQuery.builder().releaseState(1).build()).size());

        relationDao.deleteByTaskCodes(Collections.singletonList(10L));
        taskDao.deleteByTaskCodes(Collections.singletonList(10L));
        assertEquals(0, relationDao.queryByTaskCode(10L).size());
        assertEquals(0, taskDao.queryByTaskCodes(Collections.singletonList(10L)).size());
    }

    @Test
    void testRunStats() {
        Date now = new Date();
        for (TaskExecutionStatus state : Arrays.asList(TaskExecutionStatus.SUCCESS, TaskExecutionStatus.SUCCESS,
                TaskExecutionStatus.FAILURE)) {
            TaskInstance instance = new TaskInstance();
            instance.setName("t");
            instance.setTaskCode(10L);
            instance.setTaskDefinitionVersion(1);
            instance.setProjectCode(1L);
            instance.setTaskType("SEATUNNEL");
            instance.setState(state);
            instance.setSubmitTime(now);
            instance.setStartTime(now);
            instance.setEndTime(now);
            instance.setWorkflowInstanceId(1);
            taskInstanceMapper.insert(instance);
        }
        List<SeatunnelTaskRunStat> counts = relationDao.countRunsByState(Collections.singletonList(10L),
                new Date(now.getTime() - 60_000));
        assertEquals("6=1,7=2", counts.stream().sorted((a, b) -> a.getState() - b.getState())
                .map(stat -> stat.getState() + "=" + stat.getRunCount()).collect(Collectors.joining(",")));
        List<SeatunnelTaskRunStat> last = relationDao.queryLastRuns(Arrays.asList(10L, 99L));
        assertEquals(1, last.size());
        assertEquals(TaskExecutionStatus.FAILURE.getCode(), last.get(0).getState());
    }
}
