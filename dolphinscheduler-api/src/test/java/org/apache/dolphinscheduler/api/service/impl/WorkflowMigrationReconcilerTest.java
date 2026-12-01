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

package org.apache.dolphinscheduler.api.service.impl;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyCollection;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import org.apache.dolphinscheduler.dao.entity.Schedule;
import org.apache.dolphinscheduler.dao.entity.WorkflowDefinition;
import org.apache.dolphinscheduler.dao.entity.WorkflowInstance;
import org.apache.dolphinscheduler.dao.mapper.WorkflowDefinitionMapper;
import org.apache.dolphinscheduler.dao.mapper.WorkflowMigrationMapper;

import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.util.List;
import java.util.Optional;
import java.util.Set;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.mockito.junit.jupiter.MockitoSettings;
import org.mockito.quality.Strictness;
import org.springframework.transaction.support.TransactionCallback;
import org.springframework.transaction.support.TransactionTemplate;

@ExtendWith(MockitoExtension.class)
@MockitoSettings(strictness = Strictness.LENIENT)
public class WorkflowMigrationReconcilerTest {

    @InjectMocks
    private WorkflowMigrationReconciler reconciler;

    @Mock
    private WorkflowMigrationMapper migrationMapper;
    @Mock
    private WorkflowDefinitionMapper workflowDefinitionMapper;
    @Mock
    private TransactionTemplate transactionTemplate;

    @BeforeEach
    @SuppressWarnings("unchecked")
    public void setUp() {
        when(transactionTemplate.execute(any()))
                .thenAnswer(invocation -> ((TransactionCallback<Object>) invocation.getArgument(0))
                        .doInTransaction(null));
        WorkflowDefinition workflow = new WorkflowDefinition();
        workflow.setCode(1000L);
        workflow.setProjectCode(200L);
        when(workflowDefinitionMapper.queryByCode(1000L)).thenReturn(workflow);
    }

    @Test
    public void testEndedInstancesMoveThenTheWorkflowIsNotWatched() {
        reconciler.watch(Set.of(1000L, 2000L));
        // still running: moved again later
        when(migrationMapper.queryRunningInstancesInOtherProject(any(), eq(200L), any()))
                .thenReturn(List.of(new WorkflowInstance()));
        reconciler.reconcile();
        verify(migrationMapper).moveEndedWorkflowInstances(eq(List.of(1000L)), eq(200L), anyCollection());
        verify(migrationMapper).moveTaskInstances(List.of(1000L), 200L);
        verify(migrationMapper).moveAlerts(List.of(1000L), 200L);
        // the workflow 2000 was deleted
        Assertions.assertEquals(Set.of(1000L), reconciler.watched());
        // ended
        when(migrationMapper.queryRunningInstancesInOtherProject(any(), eq(200L), any())).thenReturn(List.of());
        reconciler.reconcile();
        Assertions.assertEquals(Set.of(), reconciler.watched());
    }

    @Test
    public void testWorkflowsFoundWhenTheServerStarts() {
        when(migrationMapper.queryWorkflowCodesWithInstancesInOtherProject()).thenReturn(List.of(1000L));
        reconciler.loadWatched();
        Assertions.assertEquals(Set.of(1000L), reconciler.watched());
        // a failure is only logged
        when(migrationMapper.queryWorkflowCodesWithInstancesInOtherProject()).thenThrow(new RuntimeException("db"));
        reconciler.loadWatched();
        verify(migrationMapper, never()).moveTaskInstances(any(), eq(0L));
    }

    @Test
    public void testInProject() {
        // the instance is in the project, or its workflow is
        Assertions.assertTrue(WorkflowInstanceServiceImpl.inProject(100L, 100L, 200L));
        Assertions.assertTrue(WorkflowInstanceServiceImpl.inProject(200L, 100L, 200L));
        Assertions.assertFalse(WorkflowInstanceServiceImpl.inProject(300L, 100L, 200L));
        Assertions.assertFalse(WorkflowInstanceServiceImpl.inProject(300L, null, 200L));
    }

    @Test
    public void testMillisToNextFire() {
        Schedule schedule = new Schedule();
        schedule.setCrontab("0 0 0 * * ? *");
        schedule.setTimezoneId("UTC");
        ZonedDateTime beforeMidnight = ZonedDateTime.of(2026, 11, 11, 23, 59, 58, 0, ZoneId.of("UTC"));
        Assertions.assertEquals(Optional.of(2_000L),
                WorkflowMigrationServiceImpl.millisToNextFire(schedule, beforeMidnight));
        schedule.setCrontab("not a cron");
        Assertions.assertEquals(Optional.empty(),
                WorkflowMigrationServiceImpl.millisToNextFire(schedule, beforeMidnight));
    }
}
