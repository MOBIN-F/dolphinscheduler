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

import org.apache.dolphinscheduler.dao.BaseDaoTest;
import org.apache.dolphinscheduler.dao.entity.SeatunnelSavepointBatch;
import org.apache.dolphinscheduler.dao.entity.TaskInstance;
import org.apache.dolphinscheduler.dao.mapper.TaskInstanceMapper;
import org.apache.dolphinscheduler.dao.repository.SeatunnelSavepointBatchDao;
import org.apache.dolphinscheduler.dao.repository.TaskInstanceDao;
import org.apache.dolphinscheduler.plugin.task.api.enums.TaskExecutionStatus;

import java.util.Collections;
import java.util.Date;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;

public class SeatunnelSavepointBatchDaoImplTest extends BaseDaoTest {

    @Autowired
    private SeatunnelSavepointBatchDao batchDao;

    @Autowired
    private TaskInstanceDao taskInstanceDao;

    @Autowired
    private TaskInstanceMapper taskInstanceMapper;

    @Test
    public void testTheLastBatch() {
        Assertions.assertFalse(batchDao.queryLast().isPresent());
        batchDao.insert(batch("[{\"jobId\":\"1\"}]"));
        batchDao.insert(batch("[{\"jobId\":\"2\"}]"));
        SeatunnelSavepointBatch last = batchDao.queryLast().get();
        Assertions.assertEquals("[{\"jobId\":\"2\"}]", last.getJobs());
        Assertions.assertEquals("admin", last.getOperatorName());
        Assertions.assertEquals("[10,11]", last.getTaskInstanceIds());
    }

    @Test
    public void testTheRunningAndActiveTaskInstances() {
        TaskInstance running = insert("SEATUNNEL", 1001L, TaskExecutionStatus.RUNNING_EXECUTION);
        TaskInstance killed = insert("SEATUNNEL", 1001L, TaskExecutionStatus.KILL);
        insert("SHELL", 1002L, TaskExecutionStatus.RUNNING_EXECUTION);

        Assertions.assertEquals(Collections.singletonList(running.getId()),
                taskInstanceDao.queryRunningTaskInstanceIds("SEATUNNEL"));
        Assertions.assertTrue(taskInstanceDao.existsActiveTaskInstanceAfter(1001L, running.getId() - 1));
        Assertions.assertFalse(taskInstanceDao.existsActiveTaskInstanceAfter(1001L, running.getId()));
        Assertions.assertFalse(taskInstanceDao.existsActiveTaskInstanceAfter(1001L, killed.getId()));
        insert("SEATUNNEL", 1001L, TaskExecutionStatus.SUBMITTED_SUCCESS);
        Assertions.assertTrue(taskInstanceDao.existsActiveTaskInstanceAfter(1001L, killed.getId()));
    }

    private static SeatunnelSavepointBatch batch(String jobs) {
        return SeatunnelSavepointBatch.builder()
                .operatorId(1)
                .operatorName("admin")
                .createTime(new Date())
                .jobs(jobs)
                .taskInstanceIds("[10,11]")
                .build();
    }

    private TaskInstance insert(String taskType, long taskCode, TaskExecutionStatus state) {
        TaskInstance taskInstance = new TaskInstance();
        taskInstance.setName("task");
        taskInstance.setTaskType(taskType);
        taskInstance.setTaskCode(taskCode);
        taskInstance.setState(state);
        taskInstance.setWorkflowInstanceId(1);
        taskInstance.setProjectCode(1L);
        taskInstance.setStartTime(new Date());
        taskInstanceMapper.insert(taskInstance);
        return taskInstance;
    }
}
