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

import static org.apache.dolphinscheduler.api.enums.Status.WORKFLOW_MIGRATION_ERROR;

import org.apache.dolphinscheduler.api.audit.OperatorLog;
import org.apache.dolphinscheduler.api.audit.enums.AuditType;
import org.apache.dolphinscheduler.api.dto.workflow.WorkflowMigrationReport;
import org.apache.dolphinscheduler.api.dto.workflow.WorkflowMigrationResult;
import org.apache.dolphinscheduler.api.exceptions.ApiException;
import org.apache.dolphinscheduler.api.service.WorkflowMigrationService;
import org.apache.dolphinscheduler.api.utils.Result;
import org.apache.dolphinscheduler.common.constants.Constants;
import org.apache.dolphinscheduler.dao.entity.User;

import java.util.Arrays;
import java.util.List;
import java.util.stream.Collectors;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpStatus;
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
 * Moves workflows to another project, their running jobs are not affected.
 */
@Tag(name = "WORKFLOW_DEFINITION_TAG")
@RestController
@RequestMapping("projects/{projectCode}/workflow-definition/migrate")
public class WorkflowMigrationController extends BaseController {

    @Autowired
    private WorkflowMigrationService migrationService;

    @Operation(summary = "checkWorkflowMigration", description = "CHECK_WORKFLOW_MIGRATION_NOTES")
    @Parameters({
            @Parameter(name = "codes", description = "WORKFLOW_DEFINITION_CODE_LIST", required = true, schema = @Schema(implementation = String.class, example = "3,4")),
            @Parameter(name = "targetProjectCode", description = "TARGET_PROJECT_CODE", required = true, schema = @Schema(implementation = long.class, example = "123"))
    })
    @PostMapping(value = "/check")
    @ResponseStatus(HttpStatus.OK)
    @ApiException(WORKFLOW_MIGRATION_ERROR)
    public Result<WorkflowMigrationReport> check(@Parameter(hidden = true) @RequestAttribute(value = Constants.SESSION_USER) User loginUser,
                                                 @Parameter(name = "projectCode", description = "PROJECT_CODE", required = true) @PathVariable long projectCode,
                                                 @RequestParam(value = "codes") String codes,
                                                 @RequestParam(value = "targetProjectCode") long targetProjectCode) {
        return Result.success(migrationService.check(loginUser, projectCode, parse(codes), targetProjectCode));
    }

    @Operation(summary = "migrateWorkflows", description = "MIGRATE_WORKFLOW_NOTES")
    @Parameters({
            @Parameter(name = "codes", description = "WORKFLOW_DEFINITION_CODE_LIST", required = true, schema = @Schema(implementation = String.class, example = "3,4")),
            @Parameter(name = "targetProjectCode", description = "TARGET_PROJECT_CODE", required = true, schema = @Schema(implementation = long.class, example = "123")),
            @Parameter(name = "copyProjectParameters", description = "COPY_PROJECT_PARAMETERS", schema = @Schema(implementation = boolean.class))
    })
    @PostMapping
    @ResponseStatus(HttpStatus.OK)
    @ApiException(WORKFLOW_MIGRATION_ERROR)
    @OperatorLog(auditType = AuditType.WORKFLOW_MOVE)
    public Result<WorkflowMigrationResult> migrate(@Parameter(hidden = true) @RequestAttribute(value = Constants.SESSION_USER) User loginUser,
                                                   @Parameter(name = "projectCode", description = "PROJECT_CODE", required = true) @PathVariable long projectCode,
                                                   @RequestParam(value = "codes") String codes,
                                                   @RequestParam(value = "targetProjectCode") long targetProjectCode,
                                                   @RequestParam(value = "copyProjectParameters", defaultValue = "false") boolean copyProjectParameters) {
        return Result.success(migrationService.migrate(loginUser, projectCode, parse(codes), targetProjectCode,
                copyProjectParameters));
    }

    static List<Long> parse(String codes) {
        return Arrays.stream(codes.split(",")).map(String::trim).filter(code -> !code.isEmpty()).map(Long::parseLong)
                .distinct().collect(Collectors.toList());
    }
}
