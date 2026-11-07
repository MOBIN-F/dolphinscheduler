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

package org.apache.dolphinscheduler.server.master.runner;

import org.apache.dolphinscheduler.dao.entity.TaskInstance;
import org.apache.dolphinscheduler.dao.entity.WorkflowInstance;
import org.apache.dolphinscheduler.dao.repository.TaskInstanceDao;
import org.apache.dolphinscheduler.plugin.task.api.enums.DataType;
import org.apache.dolphinscheduler.plugin.task.api.enums.Direct;
import org.apache.dolphinscheduler.plugin.task.api.model.Property;

import org.apache.commons.lang3.StringUtils;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

import lombok.extern.slf4j.Slf4j;

import org.springframework.stereotype.Component;

/**
 * Restores the savepoint of a SeaTunnel task when the run of the workflow instance checked "restore from savepoint"
 * ({@link SeatunnelRestoreOption}), else the job starts as configured.
 * <p> A job stopped with a savepoint makes the app link of its task instance {@code seatunnel-savepoint:<job id>};
 * a run that restored it and ended otherwise makes it {@code seatunnel-job:<job id>}, the same job id: the savepoint
 * is used up. The last savepoint of the task that is not used up is given to the SeaTunnel task of the worker
 * ({@code seatunnel.sh -r <job id>}).
 */
@Slf4j
@Component
public class SeatunnelSavepointParamResolver {

    /**
     * The same as {@code SeatunnelEngineTask.RESTORE_JOB_ID_PARAM} of the SeaTunnel task plugin
     */
    public static final String RESTORE_JOB_ID_PARAM = "seatunnel.restore.job_id";

    /**
     * The savepoint not restored because the run did not check "restore from savepoint", for the task log; the same
     * as {@code SeatunnelEngineTask.AVAILABLE_JOB_ID_PARAM}
     */
    public static final String AVAILABLE_JOB_ID_PARAM = "seatunnel.restore.available_job_id";

    /**
     * The run checked "restore from savepoint" but the task has no savepoint, for the task log; the same as
     * {@code SeatunnelEngineTask.RESTORE_MISSING_PARAM}
     */
    public static final String RESTORE_MISSING_PARAM = "seatunnel.restore.missing";

    static final String SAVEPOINT_APP_LINK = "seatunnel-savepoint:";

    static final String JOB_APP_LINK = "seatunnel-job:";

    private static final String SEATUNNEL = "SEATUNNEL";

    private final TaskInstanceDao taskInstanceDao;

    public SeatunnelSavepointParamResolver(TaskInstanceDao taskInstanceDao) {
        this.taskInstanceDao = taskInstanceDao;
    }

    /**
     * @return the prepared parameters with the job to restore when the run checked "restore from savepoint" and the
     * task has a savepoint
     */
    public Map<String, Property> resolve(TaskInstance taskInstance, WorkflowInstance workflowInstance,
                                         Map<String, Property> prepareParams) {
        if (!SEATUNNEL.equals(taskInstance.getTaskType())) {
            return prepareParams;
        }
        boolean restore = workflowInstance != null
                && SeatunnelRestoreOption.isRestore(workflowInstance.getCommandParam());
        Long jobId;
        try {
            jobId = lastSavepoint(taskInstance);
        } catch (Exception e) {
            log.warn("Query the savepoint of the SeaTunnel task {} failed", taskInstance.getTaskCode(), e);
            jobId = null;
        }
        Map<String, Property> result = new LinkedHashMap<>(prepareParams == null ? Collections.emptyMap()
                : prepareParams);
        if (restore && jobId != null) {
            put(result, RESTORE_JOB_ID_PARAM, String.valueOf(jobId));
            log.info("Restore the savepoint of the job {} of the SeaTunnel task {}", jobId, taskInstance.getName());
        } else if (restore) {
            put(result, RESTORE_MISSING_PARAM, "true");
        } else if (jobId != null) {
            put(result, AVAILABLE_JOB_ID_PARAM, String.valueOf(jobId));
        } else {
            return prepareParams;
        }
        return result;
    }

    /**
     * @return the job of the last savepoint of the task that is not used up, null when there is none
     */
    private Long lastSavepoint(TaskInstance taskInstance) {
        TaskInstance last = taskInstanceDao.queryLastTaskInstanceByAppLinkPrefix(taskInstance.getTaskCode(),
                SAVEPOINT_APP_LINK, taskInstance.getId());
        Long jobId = last == null ? null : savepointJobId(last.getAppLink());
        if (jobId == null) {
            return null;
        }
        if (taskInstanceDao.existsTaskInstanceByAppLinkAfter(taskInstance.getTaskCode(), JOB_APP_LINK + jobId,
                last.getId())) {
            // a later run restored it and ended otherwise
            return null;
        }
        return jobId;
    }

    private static void put(Map<String, Property> params, String name, String value) {
        params.put(name, new Property(name, Direct.IN, DataType.VARCHAR, value));
    }

    /**
     * @return the job of an app link {@code seatunnel-savepoint:<job id>}, else null
     */
    static Long savepointJobId(String appLink) {
        if (appLink == null || !appLink.startsWith(SAVEPOINT_APP_LINK)) {
            return null;
        }
        String jobId = appLink.substring(SAVEPOINT_APP_LINK.length()).trim();
        if (!StringUtils.isNumeric(jobId)) {
            return null;
        }
        try {
            return Long.valueOf(jobId);
        } catch (NumberFormatException e) {
            return null;
        }
    }
}
