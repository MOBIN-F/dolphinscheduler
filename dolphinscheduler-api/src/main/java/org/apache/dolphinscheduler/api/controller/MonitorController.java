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

package org.apache.dolphinscheduler.api.controller;

import static org.apache.dolphinscheduler.api.enums.Status.INTERNAL_SERVER_ERROR_ARGS;
import static org.apache.dolphinscheduler.api.enums.Status.LIST_MASTERS_ERROR;
import static org.apache.dolphinscheduler.api.enums.Status.QUERY_DATABASE_STATE_ERROR;
import static org.apache.dolphinscheduler.api.enums.Status.QUERY_KAFKA_LAG_ERROR;
import static org.apache.dolphinscheduler.api.enums.Status.QUERY_SEATUNNEL_CLUSTER_ERROR;
import static org.apache.dolphinscheduler.api.enums.Status.SEATUNNEL_RESTORE_ERROR;
import static org.apache.dolphinscheduler.api.enums.Status.SEATUNNEL_SAVEPOINT_ERROR;

import org.apache.dolphinscheduler.api.dto.seatunnel.KafkaLagVO;
import org.apache.dolphinscheduler.api.dto.seatunnel.SeatunnelClusterDTO;
import org.apache.dolphinscheduler.api.dto.seatunnel.SeatunnelRestoreCandidates;
import org.apache.dolphinscheduler.api.dto.seatunnel.SeatunnelRestoreResult;
import org.apache.dolphinscheduler.api.dto.seatunnel.SeatunnelSavepointResult;
import org.apache.dolphinscheduler.api.enums.Status;
import org.apache.dolphinscheduler.api.exceptions.ApiException;
import org.apache.dolphinscheduler.api.exceptions.ServiceException;
import org.apache.dolphinscheduler.api.service.MonitorService;
import org.apache.dolphinscheduler.api.service.seatunnel.KafkaLagService;
import org.apache.dolphinscheduler.api.service.seatunnel.SeatunnelClusterService;
import org.apache.dolphinscheduler.api.service.seatunnel.SeatunnelRestoreService;
import org.apache.dolphinscheduler.api.utils.Result;
import org.apache.dolphinscheduler.common.constants.Constants;
import org.apache.dolphinscheduler.common.model.Server;
import org.apache.dolphinscheduler.dao.entity.User;
import org.apache.dolphinscheduler.dao.plugin.api.monitor.DatabaseMetrics;
import org.apache.dolphinscheduler.extract.master.dto.WorkflowExecutorDTO;
import org.apache.dolphinscheduler.registry.api.enums.RegistryNodeType;
import org.apache.dolphinscheduler.task.executor.dto.TaskExecutorDTO;

import org.apache.commons.lang3.StringUtils;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.stream.Collectors;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestAttribute;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;

import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.Parameter;
import io.swagger.v3.oas.annotations.Parameters;
import io.swagger.v3.oas.annotations.media.Schema;
import io.swagger.v3.oas.annotations.tags.Tag;

@Tag(name = "MONITOR_TAG")
@RestController
@RequestMapping("/monitor")
public class MonitorController extends BaseController {

    @Autowired
    private MonitorService monitorService;

    @Autowired
    private SeatunnelClusterService seatunnelClusterService;

    @Autowired
    private KafkaLagService kafkaLagService;

    @Autowired
    private SeatunnelRestoreService seatunnelRestoreService;

    /**
     * server list
     *
     * @return server list
     */
    @Operation(summary = "listServer", description = "SERVER_LIST_NOTES")
    @GetMapping(value = "/{nodeType}")
    @ResponseStatus(HttpStatus.OK)
    @ApiException(LIST_MASTERS_ERROR)
    public Result<List<Server>> listServer(@PathVariable("nodeType") RegistryNodeType nodeType) {
        final List<Server> servers = monitorService.listServer(nodeType);
        return Result.success(servers);
    }

    /**
     * query database state
     *
     * @param loginUser login user
     * @return database state
     */
    @Operation(summary = "queryDatabaseState", description = "QUERY_DATABASE_STATE_NOTES")
    @GetMapping(value = "/databases")
    @ResponseStatus(HttpStatus.OK)
    @ApiException(QUERY_DATABASE_STATE_ERROR)
    public Result<List<DatabaseMetrics>> queryDatabaseState(@Parameter(hidden = true) @RequestAttribute(value = Constants.SESSION_USER) User loginUser) {
        List<DatabaseMetrics> databaseMetrics = monitorService.queryDatabaseState(loginUser);
        return Result.success(databaseMetrics);
    }

    /**
     * query running workflow instances on a specific master
     *
     * @param masterAddress master address in host:port format
     * @return running workflow instance list
     */
    @Operation(summary = "querySeatunnelCluster", description = "QUERY_SEATUNNEL_CLUSTER_NOTES")
    @GetMapping(value = "/seatunnel-cluster")
    @ResponseStatus(HttpStatus.OK)
    @ApiException(QUERY_SEATUNNEL_CLUSTER_ERROR)
    public Result<SeatunnelClusterDTO> querySeatunnelCluster() {
        return Result.success(seatunnelClusterService.cluster());
    }

    @Operation(summary = "savepointSeatunnelJob", description = "SAVEPOINT_SEATUNNEL_JOB_NOTES")
    @Parameters({
            @Parameter(name = "jobId", description = "the id of the job of the SeaTunnel cluster", required = true, schema = @Schema(implementation = String.class))
    })
    @PostMapping(value = "/seatunnel-cluster/jobs/{jobId}/savepoint")
    @ResponseStatus(HttpStatus.OK)
    @ApiException(SEATUNNEL_SAVEPOINT_ERROR)
    public Result<SeatunnelSavepointResult> savepointSeatunnelJob(@Parameter(hidden = true) @RequestAttribute(value = Constants.SESSION_USER) User loginUser,
                                                                  @PathVariable("jobId") String jobId) {
        return Result.success(seatunnelClusterService.savepoint(loginUser, jobId));
    }

    @Operation(summary = "savepointSeatunnelCluster", description = "SAVEPOINT_SEATUNNEL_CLUSTER_NOTES")
    @Parameters({
            @Parameter(name = "jobIds", description = "the jobs to stop, separated by commas; all the running jobs when empty", schema = @Schema(implementation = String.class))
    })
    @PostMapping(value = "/seatunnel-cluster/savepoint")
    @ResponseStatus(HttpStatus.OK)
    @ApiException(SEATUNNEL_SAVEPOINT_ERROR)
    public Result<List<SeatunnelSavepointResult>> savepointSeatunnelCluster(@Parameter(hidden = true) @RequestAttribute(value = Constants.SESSION_USER) User loginUser,
                                                                            @RequestParam(value = "jobIds", required = false) String jobIds) {
        List<String> ids = jobIds == null ? Collections.emptyList()
                : Arrays.stream(jobIds.split(",")).map(String::trim).filter(StringUtils::isNumeric)
                        .collect(Collectors.toList());
        if (jobIds != null && !jobIds.trim().isEmpty() && ids.isEmpty()) {
            throw new ServiceException(Status.REQUEST_PARAMS_NOT_VALID_ERROR, "jobIds");
        }
        return Result.success(seatunnelClusterService.savepointAll(loginUser, ids));
    }

    @Operation(summary = "querySeatunnelRestoreCandidates", description = "RESTORE_SEATUNNEL_CANDIDATES_NOTES")
    @GetMapping(value = "/seatunnel-cluster/restore-candidates")
    @ResponseStatus(HttpStatus.OK)
    @ApiException(SEATUNNEL_RESTORE_ERROR)
    public Result<SeatunnelRestoreCandidates> querySeatunnelRestoreCandidates(@Parameter(hidden = true) @RequestAttribute(value = Constants.SESSION_USER) User loginUser) {
        return Result.success(seatunnelRestoreService.candidates(loginUser));
    }

    @Operation(summary = "restoreSeatunnelCluster", description = "RESTORE_SEATUNNEL_CLUSTER_NOTES")
    @Parameters({
            @Parameter(name = "workflowInstanceIds", description = "the workflow instances to recover, separated by commas", required = true, schema = @Schema(implementation = String.class))
    })
    @PostMapping(value = "/seatunnel-cluster/restore")
    @ResponseStatus(HttpStatus.OK)
    @ApiException(SEATUNNEL_RESTORE_ERROR)
    public Result<List<SeatunnelRestoreResult>> restoreSeatunnelCluster(@Parameter(hidden = true) @RequestAttribute(value = Constants.SESSION_USER) User loginUser,
                                                                        @RequestParam("workflowInstanceIds") String workflowInstanceIds) {
        List<Integer> ids = Arrays.stream(workflowInstanceIds.split(","))
                .map(String::trim)
                .filter(StringUtils::isNumeric)
                .map(Integer::valueOf)
                .collect(Collectors.toList());
        return Result.success(seatunnelRestoreService.restore(loginUser, ids));
    }

    @Operation(summary = "queryKafkaLag", description = "QUERY_KAFKA_LAG_NOTES")
    @Parameters({
            @Parameter(name = "all", description = "false: only the tasks whose last run is running", schema = @Schema(implementation = boolean.class, example = "false"))
    })
    @GetMapping(value = "/kafka-lag")
    @ResponseStatus(HttpStatus.OK)
    @ApiException(QUERY_KAFKA_LAG_ERROR)
    public Result<List<KafkaLagVO>> queryKafkaLag(@Parameter(hidden = true) @RequestAttribute(value = Constants.SESSION_USER) User loginUser,
                                                  @RequestParam(value = "all", required = false, defaultValue = "false") boolean all) {
        return Result.success(kafkaLagService.lags(loginUser, all));
    }

    @GetMapping(value = "/masters/workflow-executors")
    @ResponseStatus(HttpStatus.OK)
    @ApiException(INTERNAL_SERVER_ERROR_ARGS)
    public Result<List<WorkflowExecutorDTO>> queryWorkflowExecutors(@Parameter(hidden = true) @RequestAttribute(value = Constants.SESSION_USER) User loginUser,
                                                                    @RequestParam("masterAddress") String masterAddress) {
        List<WorkflowExecutorDTO> workflows = monitorService.queryWorkflowExecutors(loginUser, masterAddress);
        return Result.success(workflows);
    }

    /**
     * query running task instances on a specific worker
     *
     * @param serverAddress worker address in host:port format
     * @return running task instance list
     */
    @GetMapping(value = "/workers/task-executors")
    @ResponseStatus(HttpStatus.OK)
    @ApiException(INTERNAL_SERVER_ERROR_ARGS)
    public Result<List<TaskExecutorDTO>> queryTaskExecutors(@Parameter(hidden = true) @RequestAttribute(value = Constants.SESSION_USER) User loginUser,
                                                            @RequestParam("serverAddress") String serverAddress) {
        List<TaskExecutorDTO> tasks = monitorService.queryTaskExecutors(loginUser, serverAddress);
        return Result.success(tasks);
    }

}
