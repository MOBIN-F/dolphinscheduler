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

import static org.apache.dolphinscheduler.api.enums.Status.SEATUNNEL_KAFKA_OFFSET_ERROR;

import org.apache.dolphinscheduler.api.audit.OperatorLog;
import org.apache.dolphinscheduler.api.audit.enums.AuditType;
import org.apache.dolphinscheduler.api.dto.seatunnel.KafkaStartPlanVO;
import org.apache.dolphinscheduler.api.dto.seatunnel.KafkaStartStatusVO;
import org.apache.dolphinscheduler.api.exceptions.ApiException;
import org.apache.dolphinscheduler.api.service.seatunnel.SeatunnelKafkaOffsetService;
import org.apache.dolphinscheduler.api.utils.Result;
import org.apache.dolphinscheduler.common.constants.Constants;
import org.apache.dolphinscheduler.dao.entity.User;

import java.util.Collections;
import java.util.List;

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

/**
 * The start position of the Kafka sources of the SeaTunnel tasks: set once in their consumer groups, it is not
 * repeated by the restarts, the retries or the reruns of the tasks.
 */
@Tag(name = "TASK_DEFINITION_TAG")
@RestController
@RequestMapping("projects/{projectCode}/seatunnel-kafka-offsets")
public class SeatunnelKafkaOffsetController extends BaseController {

    @Autowired
    private SeatunnelKafkaOffsetService offsetService;

    @Operation(summary = "queryKafkaStartPosition", description = "QUERY_KAFKA_START_POSITION_NOTES")
    @Parameters({
            @Parameter(name = "code", description = "TASK_DEFINITION_CODE", required = true, schema = @Schema(implementation = long.class, example = "123"))
    })
    @GetMapping
    @ResponseStatus(HttpStatus.OK)
    @ApiException(SEATUNNEL_KAFKA_OFFSET_ERROR)
    public Result<List<KafkaStartStatusVO>> status(@Parameter(hidden = true) @RequestAttribute(value = Constants.SESSION_USER) User loginUser,
                                                   @Parameter(name = "projectCode", description = "PROJECT_CODE", required = true) @PathVariable long projectCode,
                                                   @RequestParam(value = "code") long code) {
        return Result.success(offsetService.status(loginUser, projectCode, code));
    }

    @Operation(summary = "checkKafkaStartPosition", description = "CHECK_KAFKA_START_POSITION_NOTES")
    @Parameters({
            @Parameter(name = "workflowCode", description = "WORKFLOW_DEFINITION_CODE", required = true, schema = @Schema(implementation = long.class, example = "123")),
            @Parameter(name = "taskCodes", description = "TASK_DEFINITION_CODE_LIST", schema = @Schema(implementation = String.class, example = "1,2"))
    })
    @GetMapping(value = "/start-check")
    @ResponseStatus(HttpStatus.OK)
    @ApiException(SEATUNNEL_KAFKA_OFFSET_ERROR)
    public Result<List<KafkaStartStatusVO>> startCheck(@Parameter(hidden = true) @RequestAttribute(value = Constants.SESSION_USER) User loginUser,
                                                       @Parameter(name = "projectCode", description = "PROJECT_CODE", required = true) @PathVariable long projectCode,
                                                       @RequestParam(value = "workflowCode") long workflowCode,
                                                       @RequestParam(value = "taskCodes", required = false) String taskCodes) {
        List<Long> codes = taskCodes == null || taskCodes.trim().isEmpty() ? Collections.emptyList()
                : WorkflowMigrationController.parse(taskCodes);
        return Result.success(offsetService.startCheck(loginUser, projectCode, workflowCode, codes));
    }

    @Operation(summary = "previewKafkaStartPosition", description = "PREVIEW_KAFKA_START_POSITION_NOTES")
    @Parameters({
            @Parameter(name = "code", description = "TASK_DEFINITION_CODE", required = true, schema = @Schema(implementation = long.class, example = "123")),
            @Parameter(name = "sourceIndex", description = "KAFKA_SOURCE_INDEX", schema = @Schema(implementation = int.class, example = "0")),
            @Parameter(name = "kind", description = "KAFKA_START_POSITION_KIND", required = true, schema = @Schema(implementation = String.class, example = "LATEST")),
            @Parameter(name = "timestamp", description = "KAFKA_START_POSITION_TIMESTAMP", schema = @Schema(implementation = long.class))
    })
    @PostMapping(value = "/preview")
    @ResponseStatus(HttpStatus.OK)
    @ApiException(SEATUNNEL_KAFKA_OFFSET_ERROR)
    public Result<KafkaStartPlanVO> preview(@Parameter(hidden = true) @RequestAttribute(value = Constants.SESSION_USER) User loginUser,
                                            @Parameter(name = "projectCode", description = "PROJECT_CODE", required = true) @PathVariable long projectCode,
                                            @RequestParam(value = "code") long code,
                                            @RequestParam(value = "sourceIndex", defaultValue = "0") int sourceIndex,
                                            @RequestParam(value = "kind") String kind,
                                            @RequestParam(value = "timestamp", required = false) Long timestamp) {
        return Result.success(offsetService.preview(loginUser, projectCode, code, sourceIndex, kind, timestamp));
    }

    @Operation(summary = "setKafkaStartPosition", description = "SET_KAFKA_START_POSITION_NOTES")
    @Parameters({
            @Parameter(name = "code", description = "TASK_DEFINITION_CODE", required = true, schema = @Schema(implementation = long.class, example = "123")),
            @Parameter(name = "sourceIndex", description = "KAFKA_SOURCE_INDEX", schema = @Schema(implementation = int.class, example = "0")),
            @Parameter(name = "kind", description = "KAFKA_START_POSITION_KIND", required = true, schema = @Schema(implementation = String.class, example = "LATEST")),
            @Parameter(name = "timestamp", description = "KAFKA_START_POSITION_TIMESTAMP", schema = @Schema(implementation = long.class))
    })
    @PostMapping(value = "/apply")
    @ResponseStatus(HttpStatus.OK)
    @ApiException(SEATUNNEL_KAFKA_OFFSET_ERROR)
    @OperatorLog(auditType = AuditType.SEATUNNEL_KAFKA_OFFSET_SET)
    public Result<KafkaStartPlanVO> apply(@Parameter(hidden = true) @RequestAttribute(value = Constants.SESSION_USER) User loginUser,
                                          @Parameter(name = "projectCode", description = "PROJECT_CODE", required = true) @PathVariable long projectCode,
                                          @RequestParam(value = "code") long code,
                                          @RequestParam(value = "sourceIndex", defaultValue = "0") int sourceIndex,
                                          @RequestParam(value = "kind") String kind,
                                          @RequestParam(value = "timestamp", required = false) Long timestamp) {
        return Result.success(offsetService.apply(loginUser, projectCode, code, sourceIndex, kind, timestamp));
    }
}
