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

import org.apache.dolphinscheduler.ai.connection.FieldLineage;
import org.apache.dolphinscheduler.api.dto.ai.AiConversationRequest;
import org.apache.dolphinscheduler.api.dto.ai.AiConversationVO;
import org.apache.dolphinscheduler.api.dto.ai.ScheduleSuggestRequest;
import org.apache.dolphinscheduler.api.dto.ai.ScheduleSuggestionVO;
import org.apache.dolphinscheduler.api.dto.ai.SeatunnelAiChatRequest;
import org.apache.dolphinscheduler.api.dto.ai.SeatunnelLineageRequest;
import org.apache.dolphinscheduler.api.service.AiAssistantService;
import org.apache.dolphinscheduler.api.utils.Result;
import org.apache.dolphinscheduler.common.constants.Constants;
import org.apache.dolphinscheduler.dao.entity.User;

import java.util.Map;

import javax.servlet.http.HttpServletResponse;

import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestAttribute;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.Parameter;
import io.swagger.v3.oas.annotations.tags.Tag;

/**
 * AI assistant.
 */
@Tag(name = "AI_ASSISTANT_TAG")
@RestController
@RequestMapping("/ai")
public class AiAssistantController extends BaseController {

    private final AiAssistantService aiAssistantService;

    public AiAssistantController(AiAssistantService aiAssistantService) {
        this.aiAssistantService = aiAssistantService;
    }

    @Operation(summary = "aiAssistantStatus", description = "AI_ASSISTANT_STATUS_NOTES")
    @GetMapping(value = "/status")
    @ResponseStatus(HttpStatus.OK)
    public Result<Map<String, Object>> status(@Parameter(hidden = true) @RequestAttribute(value = Constants.SESSION_USER) User loginUser) {
        return Result.success(aiAssistantService.status());
    }

    /**
     * Chat with the SeaTunnel config assistant, the reply is streamed as server-sent events.
     */
    @Operation(summary = "seatunnelAiChat", description = "SEATUNNEL_AI_CHAT_NOTES")
    @PostMapping(value = "/seatunnel/chat", consumes = MediaType.APPLICATION_JSON_VALUE, produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public SseEmitter seatunnelChat(@Parameter(hidden = true) @RequestAttribute(value = Constants.SESSION_USER) User loginUser,
                                    @RequestBody SeatunnelAiChatRequest request,
                                    @Parameter(hidden = true) HttpServletResponse response) {
        SseEmitter emitter = aiAssistantService.seatunnelChat(loginUser, request);
        noProxyBuffering(response);
        return emitter;
    }

    /**
     * Resume a chat request after the connection dropped: the events after the given one, then the next ones.
     */
    @Operation(summary = "resumeSeatunnelAiChat", description = "RESUME_SEATUNNEL_AI_CHAT_NOTES")
    @GetMapping(value = "/seatunnel/chat/{turnId}/events")
    public SseEmitter resumeSeatunnelChat(@Parameter(hidden = true) @RequestAttribute(value = Constants.SESSION_USER) User loginUser,
                                          @PathVariable("turnId") String turnId,
                                          @RequestParam(value = "after", required = false, defaultValue = "0") long after,
                                          @Parameter(hidden = true) HttpServletResponse response) {
        SseEmitter emitter = aiAssistantService.resumeSeatunnelChat(loginUser, turnId, after);
        noProxyBuffering(response);
        return emitter;
    }

    /**
     * Stop a chat request, it goes on when only the connection drops.
     */
    @Operation(summary = "cancelSeatunnelAiChat", description = "CANCEL_SEATUNNEL_AI_CHAT_NOTES")
    @PostMapping(value = "/seatunnel/chat/{turnId}/cancel")
    public Result<Void> cancelSeatunnelChat(@Parameter(hidden = true) @RequestAttribute(value = Constants.SESSION_USER) User loginUser,
                                            @PathVariable("turnId") String turnId) {
        aiAssistantService.cancelSeatunnelChat(loginUser, turnId);
        return Result.success();
    }

    /**
     * The fields of a SeaTunnel config from the sources to the sinks, shown next to the script: the config is only
     * parsed, the LLM is not called.
     */
    @Operation(summary = "seatunnelAiLineage", description = "SEATUNNEL_AI_LINEAGE_NOTES")
    @PostMapping(value = "/seatunnel/lineage", consumes = MediaType.APPLICATION_JSON_VALUE)
    @ResponseStatus(HttpStatus.OK)
    public Result<FieldLineage> seatunnelLineage(@Parameter(hidden = true) @RequestAttribute(value = Constants.SESSION_USER) User loginUser,
                                                 @RequestBody SeatunnelLineageRequest request) {
        return Result.success(aiAssistantService.seatunnelLineage(loginUser, request));
    }

    /**
     * nginx buffers the responses by default, the events would arrive late or all at once
     */
    private static void noProxyBuffering(HttpServletResponse response) {
        if (response != null) {
            response.setHeader("X-Accel-Buffering", "no");
            response.setHeader("Cache-Control", "no-cache");
        }
    }

    /**
     * Turn the description of a schedule into its settings, shown to the user before they are applied.
     */
    @Operation(summary = "aiSuggestSchedule", description = "AI_SUGGEST_SCHEDULE_NOTES")
    @PostMapping(value = "/schedule", consumes = MediaType.APPLICATION_JSON_VALUE)
    @ResponseStatus(HttpStatus.OK)
    public Result<ScheduleSuggestionVO> suggestSchedule(@Parameter(hidden = true) @RequestAttribute(value = Constants.SESSION_USER) User loginUser,
                                                        @RequestBody ScheduleSuggestRequest request) {
        return Result.success(aiAssistantService.suggestSchedule(loginUser, request));
    }

    @Operation(summary = "queryAiConversation", description = "QUERY_AI_CONVERSATION_NOTES")
    @GetMapping(value = "/conversations")
    @ResponseStatus(HttpStatus.OK)
    public Result<AiConversationVO> queryConversation(@Parameter(hidden = true) @RequestAttribute(value = Constants.SESSION_USER) User loginUser,
                                                      @RequestParam("projectCode") long projectCode,
                                                      @RequestParam("taskCode") long taskCode,
                                                      @RequestParam(value = "assistant", defaultValue = "seatunnel") String assistant) {
        return Result.success(aiAssistantService.queryConversation(loginUser, projectCode, taskCode, assistant));
    }

    @Operation(summary = "saveAiConversation", description = "SAVE_AI_CONVERSATION_NOTES")
    @PutMapping(value = "/conversations", consumes = MediaType.APPLICATION_JSON_VALUE)
    @ResponseStatus(HttpStatus.OK)
    public Result<Void> saveConversation(@Parameter(hidden = true) @RequestAttribute(value = Constants.SESSION_USER) User loginUser,
                                         @RequestBody AiConversationRequest request) {
        aiAssistantService.saveConversation(loginUser, request);
        return Result.success();
    }

    @Operation(summary = "deleteAiConversation", description = "DELETE_AI_CONVERSATION_NOTES")
    @DeleteMapping(value = "/conversations")
    @ResponseStatus(HttpStatus.OK)
    public Result<Void> deleteConversation(@Parameter(hidden = true) @RequestAttribute(value = Constants.SESSION_USER) User loginUser,
                                           @RequestParam("projectCode") long projectCode,
                                           @RequestParam("taskCode") long taskCode,
                                           @RequestParam(value = "assistant", defaultValue = "seatunnel") String assistant) {
        aiAssistantService.deleteConversation(loginUser, projectCode, taskCode, assistant);
        return Result.success();
    }
}
