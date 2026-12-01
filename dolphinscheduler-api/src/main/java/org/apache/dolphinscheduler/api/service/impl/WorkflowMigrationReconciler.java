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

import org.apache.dolphinscheduler.dao.entity.WorkflowDefinition;
import org.apache.dolphinscheduler.dao.mapper.WorkflowDefinitionMapper;
import org.apache.dolphinscheduler.dao.mapper.WorkflowMigrationMapper;

import java.util.Collection;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

import javax.annotation.PostConstruct;
import javax.annotation.PreDestroy;

import lombok.extern.slf4j.Slf4j;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

import com.google.common.util.concurrent.ThreadFactoryBuilder;

/**
 * Moves the instances of the moved workflows which were running when they moved, once they end: the master writes
 * them back with their project while they run. The workflows are found when they move, and once when the api
 * server starts (e.g. after a restart); several api servers do the same updates.
 */
@Component
@Slf4j
public class WorkflowMigrationReconciler {

    static final long PERIOD_SECONDS = 60L;

    private final Set<Long> watched = ConcurrentHashMap.newKeySet();
    private ScheduledExecutorService executor;

    @Autowired
    private WorkflowMigrationMapper migrationMapper;
    @Autowired
    private WorkflowDefinitionMapper workflowDefinitionMapper;
    @Autowired
    private TransactionTemplate transactionTemplate;

    @PostConstruct
    public void start() {
        executor = Executors.newSingleThreadScheduledExecutor(
                new ThreadFactoryBuilder().setDaemon(true).setNameFormat("workflow-migration-reconciler").build());
        executor.schedule(this::loadWatched, PERIOD_SECONDS, TimeUnit.SECONDS);
        executor.scheduleWithFixedDelay(this::reconcileSafely, PERIOD_SECONDS, PERIOD_SECONDS, TimeUnit.SECONDS);
    }

    @PreDestroy
    public void stop() {
        if (executor != null) {
            executor.shutdownNow();
        }
    }

    /**
     * Watches the workflows with instances left in another project
     */
    public void watch(Collection<Long> workflowCodes) {
        watched.addAll(workflowCodes);
    }

    Set<Long> watched() {
        return watched;
    }

    void loadWatched() {
        try {
            List<Long> codes = migrationMapper.queryWorkflowCodesWithInstancesInOtherProject();
            watched.addAll(codes);
            if (!codes.isEmpty()) {
                log.info("The workflows {} have instances in another project, they are moved when they end", codes);
            }
        } catch (Exception e) {
            log.warn("Failed to find the instances of the moved workflows", e);
        }
    }

    private void reconcileSafely() {
        try {
            reconcile();
        } catch (Exception e) {
            log.warn("Failed to move the ended instances of the moved workflows", e);
        }
    }

    void reconcile() {
        for (Long code : watched) {
            WorkflowDefinition workflow = workflowDefinitionMapper.queryByCode(code);
            if (workflow == null) {
                watched.remove(code);
                continue;
            }
            long to = workflow.getProjectCode();
            List<Long> codes = List.of(code);
            Integer moved = transactionTemplate.execute(status -> {
                int instances = migrationMapper.moveEndedWorkflowInstances(codes, to,
                        WorkflowMigrationServiceImpl.ENDED_STATES);
                migrationMapper.moveTaskInstances(codes, to);
                migrationMapper.moveAlerts(codes, to);
                return instances;
            });
            if (moved != null && moved > 0) {
                log.info("Moved {} ended instances of the workflow {} to the project {}", moved, code, to);
            }
            if (migrationMapper.queryRunningInstancesInOtherProject(codes, to,
                    WorkflowMigrationServiceImpl.ENDED_STATES).isEmpty()) {
                watched.remove(code);
            }
        }
    }
}
