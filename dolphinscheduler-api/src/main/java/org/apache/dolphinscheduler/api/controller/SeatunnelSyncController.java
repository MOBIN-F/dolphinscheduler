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

import org.apache.dolphinscheduler.api.dto.seatunnel.SeatunnelSyncFilters;
import org.apache.dolphinscheduler.api.dto.seatunnel.SeatunnelSyncQueryRequest;
import org.apache.dolphinscheduler.api.dto.seatunnel.SeatunnelSyncRefreshResult;
import org.apache.dolphinscheduler.api.dto.seatunnel.SeatunnelSyncRelationVO;
import org.apache.dolphinscheduler.api.dto.seatunnel.SeatunnelSyncSummary;
import org.apache.dolphinscheduler.api.dto.seatunnel.SeatunnelTaskNameRequest;
import org.apache.dolphinscheduler.api.service.seatunnel.SeatunnelSyncService;
import org.apache.dolphinscheduler.api.utils.PageInfo;
import org.apache.dolphinscheduler.api.utils.Result;
import org.apache.dolphinscheduler.common.constants.Constants;
import org.apache.dolphinscheduler.dao.entity.User;

import java.nio.charset.StandardCharsets;
import java.text.SimpleDateFormat;
import java.util.Date;
import java.util.List;

import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestAttribute;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;

import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.Parameter;
import io.swagger.v3.oas.annotations.tags.Tag;

/**
 * The synchronization relations of the SeaTunnel tasks: which tables and topics they read, and where they write
 * them. The relations of the projects of the user only.
 */
@Tag(name = "SEATUNNEL_SYNC_TAG")
@RestController
@RequestMapping("/seatunnel-sync")
public class SeatunnelSyncController extends BaseController {

    private final SeatunnelSyncService syncService;

    public SeatunnelSyncController(SeatunnelSyncService syncService) {
        this.syncService = syncService;
    }

    @Operation(summary = "querySeatunnelSyncRelations", description = "QUERY_SEATUNNEL_SYNC_RELATIONS_NOTES")
    @GetMapping(value = "/relations")
    @ResponseStatus(HttpStatus.OK)
    public Result<PageInfo<SeatunnelSyncRelationVO>> relations(@Parameter(hidden = true) @RequestAttribute(value = Constants.SESSION_USER) User loginUser,
                                                               SeatunnelSyncQueryRequest request,
                                                               @RequestParam("pageNo") Integer pageNo,
                                                               @RequestParam("pageSize") Integer pageSize) {
        checkPageParams(pageNo, pageSize);
        return Result.success(syncService.relations(loginUser, request, pageNo, pageSize));
    }

    @Operation(summary = "seatunnelSyncSummary", description = "SEATUNNEL_SYNC_SUMMARY_NOTES")
    @GetMapping(value = "/summary")
    @ResponseStatus(HttpStatus.OK)
    public Result<SeatunnelSyncSummary> summary(@Parameter(hidden = true) @RequestAttribute(value = Constants.SESSION_USER) User loginUser,
                                                SeatunnelSyncQueryRequest request) {
        return Result.success(syncService.summary(loginUser, request));
    }

    @Operation(summary = "seatunnelSyncFilters", description = "SEATUNNEL_SYNC_FILTERS_NOTES")
    @GetMapping(value = "/filters")
    @ResponseStatus(HttpStatus.OK)
    public Result<SeatunnelSyncFilters> filters(@Parameter(hidden = true) @RequestAttribute(value = Constants.SESSION_USER) User loginUser) {
        return Result.success(syncService.filters(loginUser));
    }

    @Operation(summary = "exportSeatunnelSyncRelations", description = "EXPORT_SEATUNNEL_SYNC_RELATIONS_NOTES")
    @GetMapping(value = "/export")
    public ResponseEntity<byte[]> export(@Parameter(hidden = true) @RequestAttribute(value = Constants.SESSION_USER) User loginUser,
                                         SeatunnelSyncQueryRequest request) {
        byte[] csv = syncService.exportCsv(loginUser, request).getBytes(StandardCharsets.UTF_8);
        String fileName = "seatunnel-sync-" + new SimpleDateFormat("yyyyMMdd-HHmmss").format(new Date()) + ".csv";
        return ResponseEntity.ok()
                .header(HttpHeaders.CONTENT_DISPOSITION, "attachment; filename=\"" + fileName + "\"")
                .contentType(new MediaType("text", "csv", StandardCharsets.UTF_8))
                .body(csv);
    }

    @Operation(summary = "refreshSeatunnelSyncRelations", description = "REFRESH_SEATUNNEL_SYNC_RELATIONS_NOTES")
    @PostMapping(value = "/refresh")
    @ResponseStatus(HttpStatus.OK)
    public Result<SeatunnelSyncRefreshResult> refresh(@Parameter(hidden = true) @RequestAttribute(value = Constants.SESSION_USER) User loginUser,
                                                      @RequestParam(value = "taskCodes", required = false) List<Long> taskCodes) {
        return Result.success(syncService.refresh(loginUser, taskCodes));
    }

    @Operation(summary = "seatunnelTaskName", description = "SEATUNNEL_TASK_NAME_NOTES")
    @PostMapping(value = "/task-name", consumes = MediaType.APPLICATION_JSON_VALUE)
    @ResponseStatus(HttpStatus.OK)
    public Result<String> taskName(@Parameter(hidden = true) @RequestAttribute(value = Constants.SESSION_USER) User loginUser,
                                   @RequestBody SeatunnelTaskNameRequest request) {
        return Result.success(syncService.taskName(request.getScript()));
    }
}
