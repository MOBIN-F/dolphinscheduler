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

import static org.apache.dolphinscheduler.api.constants.ApiFuncIdentificationConstant.WORKFLOW_DEFINITION;
import static org.apache.dolphinscheduler.api.constants.ApiFuncIdentificationConstant.WORKFLOW_UPDATE;

import org.apache.dolphinscheduler.ai.config.AiProperties;
import org.apache.dolphinscheduler.ai.connection.ConnectionSelection;
import org.apache.dolphinscheduler.ai.connection.ConnectionType;
import org.apache.dolphinscheduler.ai.connection.FieldLineage;
import org.apache.dolphinscheduler.ai.connection.ObjectDescription;
import org.apache.dolphinscheduler.ai.connection.SeatunnelConnection;
import org.apache.dolphinscheduler.ai.connection.SinkTableChecker;
import org.apache.dolphinscheduler.ai.schedule.ScheduleAssistant;
import org.apache.dolphinscheduler.ai.seatunnel.agent.AgentEventListener;
import org.apache.dolphinscheduler.ai.seatunnel.agent.AgentStep;
import org.apache.dolphinscheduler.ai.seatunnel.agent.DataSample;
import org.apache.dolphinscheduler.ai.seatunnel.agent.HttpResponseSample;
import org.apache.dolphinscheduler.ai.seatunnel.agent.SeatunnelChatRequest;
import org.apache.dolphinscheduler.ai.seatunnel.agent.SeatunnelConfigAgent;
import org.apache.dolphinscheduler.ai.seatunnel.agent.SeatunnelProposal;
import org.apache.dolphinscheduler.ai.seatunnel.validation.SeatunnelEngineChecker;
import org.apache.dolphinscheduler.ai.seatunnel.validation.ValidationIssue;
import org.apache.dolphinscheduler.ai.seatunnel.validation.ValidationResult;
import org.apache.dolphinscheduler.ai.security.CredentialRedactor;
import org.apache.dolphinscheduler.api.dto.ai.AiConversationMessage;
import org.apache.dolphinscheduler.api.dto.ai.AiConversationRequest;
import org.apache.dolphinscheduler.api.dto.ai.AiConversationStep;
import org.apache.dolphinscheduler.api.dto.ai.AiConversationVO;
import org.apache.dolphinscheduler.api.dto.ai.ScheduleSuggestRequest;
import org.apache.dolphinscheduler.api.dto.ai.ScheduleSuggestionVO;
import org.apache.dolphinscheduler.api.dto.ai.SeatunnelAiChatRequest;
import org.apache.dolphinscheduler.api.dto.ai.SeatunnelLineageRequest;
import org.apache.dolphinscheduler.api.dto.seatunnel.ConnectionContextRequest;
import org.apache.dolphinscheduler.api.dto.seatunnel.ConnectionSelectionRequest;
import org.apache.dolphinscheduler.api.enums.Status;
import org.apache.dolphinscheduler.api.exceptions.ServiceException;
import org.apache.dolphinscheduler.api.service.AiAssistantService;
import org.apache.dolphinscheduler.api.service.ProjectService;
import org.apache.dolphinscheduler.api.service.seatunnel.SeatunnelConnectionService;
import org.apache.dolphinscheduler.common.constants.Constants;
import org.apache.dolphinscheduler.common.utils.JSONUtils;
import org.apache.dolphinscheduler.dao.entity.AiConversation;
import org.apache.dolphinscheduler.dao.entity.User;
import org.apache.dolphinscheduler.dao.repository.AiConversationDao;
import org.apache.dolphinscheduler.dao.repository.UserDao;
import org.apache.dolphinscheduler.service.cron.CronUtils;
import org.apache.dolphinscheduler.service.exceptions.CronParseException;

import org.apache.commons.lang3.StringUtils;

import java.nio.charset.StandardCharsets;
import java.time.DateTimeException;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Deque;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import javax.annotation.PreDestroy;

import lombok.extern.slf4j.Slf4j;

import org.springframework.beans.factory.ObjectProvider;
import org.springframework.context.i18n.LocaleContextHolder;
import org.springframework.stereotype.Service;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import com.fasterxml.jackson.core.type.TypeReference;
import com.google.common.cache.Cache;
import com.google.common.cache.CacheBuilder;
import com.google.common.util.concurrent.ThreadFactoryBuilder;

@Service
@Slf4j
public class AiAssistantServiceImpl implements AiAssistantService {

    private static final long RATE_LIMIT_WINDOW_MILLIS = TimeUnit.MINUTES.toMillis(1);

    private static final Set<String> ASSISTANTS = Set.of("seatunnel");
    private static final Set<String> ROLES = Set.of("user", "assistant");
    private static final int MAX_SAVED_MESSAGES = 200;
    private static final int MAX_MESSAGE_LENGTH = 20000;
    private static final int MAX_CONVERSATION_BYTES = 1024 * 1024;
    private static final int MAX_CONTEXT_BYTES = 256 * 1024;
    private static final int MAX_SAVED_STEPS = 60;
    private static final int MAX_SCHEDULE_TEXT = 500;
    private static final DateTimeFormatter SCHEDULE_TIME = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");

    private final AiProperties aiProperties;
    private final ObjectProvider<SeatunnelConfigAgent> seatunnelAgent;
    private final ObjectProvider<SeatunnelEngineChecker> engineChecker;
    private final ProjectService projectService;
    private final AiConversationDao aiConversationDao;
    private final UserDao userDao;
    private final SeatunnelConnectionService connectionService;
    private final ObjectProvider<ScheduleAssistant> scheduleAssistant;

    /**
     * Each request runs several LLM calls and a validation process, so the concurrency is bounded.
     */
    private final ExecutorService executor;

    /**
     * The requests, independent of the connections of the browsers
     */
    private final SeatunnelChatTurns turns;

    // user id -> request times in the current window
    /**
     * The tables of the sinks read for the field mapping, which is asked again while the user edits the script
     */
    private final Cache<String, ObjectDescription> describedTables = CacheBuilder.newBuilder()
            .expireAfterWrite(60, TimeUnit.SECONDS)
            .maximumSize(1000)
            .build();

    private final Cache<Integer, Deque<Long>> requestTimes = CacheBuilder.newBuilder()
            .expireAfterAccess(RATE_LIMIT_WINDOW_MILLIS, TimeUnit.MILLISECONDS)
            .maximumSize(10000)
            .build();

    public AiAssistantServiceImpl(AiProperties aiProperties, ObjectProvider<SeatunnelConfigAgent> seatunnelAgent,
                                  ObjectProvider<SeatunnelEngineChecker> engineChecker,
                                  ProjectService projectService, AiConversationDao aiConversationDao,
                                  UserDao userDao, SeatunnelConnectionService connectionService,
                                  ObjectProvider<ScheduleAssistant> scheduleAssistant) {
        this.aiProperties = aiProperties;
        this.seatunnelAgent = seatunnelAgent;
        this.engineChecker = engineChecker;
        this.projectService = projectService;
        this.aiConversationDao = aiConversationDao;
        this.userDao = userDao;
        this.connectionService = connectionService;
        this.scheduleAssistant = scheduleAssistant;
        AiProperties.Chat chat = aiProperties.getChat();
        int core = Math.max(1, chat.getCoreThreads());
        // a request waits in the queue only when the core threads are busy
        this.executor = new ThreadPoolExecutor(core, Math.max(core, chat.getMaxThreads()), 60, TimeUnit.SECONDS,
                new ArrayBlockingQueue<>(Math.max(1, chat.getQueueCapacity())),
                new ThreadFactoryBuilder().setNameFormat("ai-assistant-%d").setDaemon(true).build());
        this.turns = new SeatunnelChatTurns(chat);
    }

    @Override
    public Map<String, Object> status() {
        Map<String, Object> status = new HashMap<>();
        status.put("enabled", aiProperties.isEnabled());
        SeatunnelEngineChecker checker = engineChecker.getIfAvailable();
        status.put("seatunnelEngineValidation", checker != null && checker.isEnabled());
        status.put("seatunnelVersion", aiProperties.getSeatunnel().getVersion());
        return status;
    }

    @Override
    public SseEmitter seatunnelChat(User loginUser, SeatunnelAiChatRequest request) {
        SeatunnelConfigAgent agent = seatunnelAgent.getIfAvailable();
        if (!aiProperties.isEnabled() || agent == null) {
            throw new ServiceException(Status.AI_ASSISTANT_NOT_ENABLED);
        }
        if (StringUtils.isBlank(request.getUserInput())) {
            throw new ServiceException(Status.AI_ASSISTANT_INPUT_EMPTY);
        }
        projectService.checkProjectAndAuthThrowException(loginUser, request.getProjectCode(), WORKFLOW_UPDATE);
        acquire(loginUser);

        // Checks that the user may use the selected connections, the secrets stay on the server
        SeatunnelConnectionService.ResolvedContext connections =
                connectionService.resolve(loginUser, request.getConnections(), request.getTaskCode());
        SeatunnelChatRequest chatRequest = new SeatunnelChatRequest(request.getHistory(), request.getUserInput(),
                request.getCurrentScript(), request.getContext(), connections.getSelections(),
                connections.getReferences(), connectionService.toolBackend(loginUser), request.getTaskCode());
        // The request goes on when the connection of the browser drops, the browser resumes it with its id
        SeatunnelChatTurns.ChatTurn turn = turns.create(loginUser.getId());
        turn.publish("turn", Map.of("turnId", turn.id()));
        turn.publish("status", statusData(AgentEventListener.STATUS_QUEUED, null));
        try {
            executor.execute(() -> {
                long start = System.currentTimeMillis();
                SseEventListener listener = new SseEventListener(turn);
                try {
                    agent.chat(chatRequest, listener, turn::isCancelled);
                } finally {
                    turn.finish();
                }
                // Audit log, the conversation content is not logged
                log.info("AI assistant request finished, user: {}, project: {}, history size: {}, proposal: {}, "
                        + "valid: {}, fix attempts: {}, cancelled: {}, cost: {}ms", loginUser.getUserName(),
                        request.getProjectCode(), chatRequest.history().size(), listener.proposal != null,
                        listener.proposal != null && listener.proposal.valid(),
                        listener.proposal == null ? 0 : listener.proposal.fixAttempts(), turn.isCancelled(),
                        System.currentTimeMillis() - start);
            });
        } catch (RejectedExecutionException e) {
            turns.remove(turn);
            throw new ServiceException(Status.AI_ASSISTANT_BUSY);
        }
        return turns.subscribe(turn, 0);
    }

    @Override
    public SseEmitter resumeSeatunnelChat(User loginUser, String turnId, long after) {
        if (!aiProperties.isEnabled()) {
            throw new ServiceException(Status.AI_ASSISTANT_NOT_ENABLED);
        }
        SeatunnelChatTurns.ChatTurn turn = turns.get(turnId)
                .filter(found -> found.userId() == loginUser.getId())
                .orElseThrow(() -> new ServiceException(Status.AI_ASSISTANT_TURN_NOT_FOUND));
        return turns.subscribe(turn, Math.max(0, after));
    }

    @Override
    public void cancelSeatunnelChat(User loginUser, String turnId) {
        turns.get(turnId).filter(turn -> turn.userId() == loginUser.getId()).ifPresent(turn -> {
            log.info("User {} stopped the AI assistant request {}", loginUser.getUserName(), turnId);
            turn.cancel();
        });
    }

    private static Map<String, Object> statusData(String status, String detail) {
        Map<String, Object> data = new HashMap<>();
        data.put("status", status);
        data.put("detail", detail);
        return data;
    }

    @Override
    public FieldLineage seatunnelLineage(User loginUser, SeatunnelLineageRequest request) {
        // Read only, also when viewing a task; the assistant does not need to be enabled, nothing is generated
        projectService.checkProjectAndAuthThrowException(loginUser, request.getProjectCode(), WORKFLOW_DEFINITION);
        String script = StringUtils.defaultString(request.getScript());
        if (StringUtils.isBlank(script)) {
            return new FieldLineage(new ArrayList<>(), new ArrayList<>());
        }
        // The user may use the selected connections, their structures come with the request
        List<ConnectionSelection> selections = request.getConnections() == null ? new ArrayList<>()
                : connectionService.resolve(loginUser, request.getConnections(), request.getTaskCode()).getSelections();
        try {
            FieldLineage lineage = SinkTableChecker.lineage(script, selections);
            // The tables of the sinks which are not selected: read with the connection the sink references, so that
            // all their columns are listed
            List<String> notes = new ArrayList<>();
            List<ConnectionSelection> tables = new ArrayList<>();
            for (FieldLineage.SinkLineage sink : lineage.sinks()) {
                if (sink.existingTable() || sink.connection() == null || sink.object() == null) {
                    continue;
                }
                ConnectionSelection table = describedTable(loginUser, sink, notes);
                if (table != null) {
                    tables.add(table);
                }
            }
            if (tables.isEmpty() && notes.isEmpty()) {
                return lineage;
            }
            List<ConnectionSelection> all = new ArrayList<>(selections);
            all.addAll(tables);
            FieldLineage described = tables.isEmpty() ? lineage : SinkTableChecker.lineage(script, all);
            List<String> allNotes = new ArrayList<>(described.notes());
            allNotes.addAll(notes);
            return new FieldLineage(described.sinks(), allNotes);
        } catch (ServiceException e) {
            throw e;
        } catch (RuntimeException e) {
            log.warn("Failed to derive the fields of the SeaTunnel config", e);
            throw new ServiceException(Status.SEATUNNEL_LINEAGE_ERROR, e.getMessage());
        }
    }

    /**
     * @return the table of a sink read with the connection the sink references, null when it can not be read: the
     *         user may not use the connection, the table does not exist yet, ...
     */
    private ConnectionSelection describedTable(User loginUser, FieldLineage.SinkLineage sink, List<String> notes) {
        String key = loginUser.getId() + "|" + sink.connection() + "|" + sink.object();
        try {
            ObjectDescription description = describedTables.get(key,
                    () -> connectionService.describe(loginUser, sink.connection(), sink.object()));
            Optional<SeatunnelConnection> connection = connectionService.allConnections().stream()
                    .filter(item -> item.key().equals(sink.connection())).findFirst();
            if (!connection.isPresent() || description.fields().isEmpty()) {
                return null;
            }
            return new ConnectionSelection(ConnectionType.Role.SINK, connection.get(), List.of(sink.object()), null,
                    null, null, List.of(description));
        } catch (Exception e) {
            Throwable cause = e.getCause() != null && !(e instanceof ServiceException) ? e.getCause() : e;
            notes.add(sink.plugin() + " (" + sink.location() + "): the columns of " + sink.object()
                    + " can not be read with the connection " + sink.connection() + ": " + cause.getMessage());
            return null;
        }
    }

    @Override
    public AiConversationVO queryConversation(User loginUser, long projectCode, long taskCode, String assistant) {
        // Also read when viewing a task, e.g. in a workflow instance
        checkConversationAccess(loginUser, projectCode, assistant, WORKFLOW_DEFINITION);
        Optional<AiConversation> conversation = queryConversationOfProject(loginUser, projectCode, taskCode,
                assistant);
        if (!conversation.isPresent()) {
            return new AiConversationVO(new ArrayList<>(), null, null, null);
        }
        List<AiConversationMessage> messages = JSONUtils.parseObject(conversation.get().getMessages(),
                new TypeReference<List<AiConversationMessage>>() {
                });
        Integer updateUser = conversation.get().getUpdateUser();
        User user = updateUser == null ? null : userDao.queryById(updateUser);
        String context = conversation.get().getContext();
        return new AiConversationVO(messages == null ? new ArrayList<>() : messages,
                conversation.get().getUpdateTime(), user == null ? null : user.getUserName(),
                StringUtils.isBlank(context) ? null : JSONUtils.parseObject(context, ConnectionContextRequest.class));
    }

    @Override
    public void saveConversation(User loginUser, AiConversationRequest request) {
        checkConversationAccess(loginUser, request.getProjectCode(), request.getAssistant(), WORKFLOW_UPDATE);
        queryConversationOfProject(loginUser, request.getProjectCode(), request.getTaskCode(),
                request.getAssistant());
        List<AiConversationMessage> messages = sanitize(loginUser, request.getMessages());
        String json = JSONUtils.toJsonString(messages);
        // Drop the oldest messages until the conversation fits
        while (messages.size() > 1 && json.getBytes(StandardCharsets.UTF_8).length > MAX_CONVERSATION_BYTES) {
            messages = messages.subList(1, messages.size());
            json = JSONUtils.toJsonString(messages);
        }
        aiConversationDao.upsert(AiConversation.builder()
                .taskCode(request.getTaskCode())
                .projectCode(request.getProjectCode())
                .assistant(request.getAssistant())
                .messages(json)
                .context(contextJson(request.getContext()))
                .updateUser(loginUser.getId())
                .build());
    }

    @Override
    public void deleteConversation(User loginUser, long projectCode, long taskCode, String assistant) {
        checkConversationAccess(loginUser, projectCode, assistant, WORKFLOW_UPDATE);
        queryConversationOfProject(loginUser, projectCode, taskCode, assistant);
        aiConversationDao.deleteByTaskCode(taskCode, assistant);
        log.info("AI assistant conversation deleted, user: {}, project: {}, task: {}, assistant: {}",
                loginUser.getUserName(), projectCode, taskCode, assistant);
    }

    /**
     * @return the selected connections as json, the field descriptions are dropped when they are too large
     */
    static String contextJson(ConnectionContextRequest context) {
        if (context == null) {
            return null;
        }
        String json = JSONUtils.toJsonString(context);
        if (json.getBytes(StandardCharsets.UTF_8).length <= MAX_CONTEXT_BYTES) {
            return json;
        }
        for (ConnectionSelectionRequest selection : Arrays.asList(context.getSource(), context.getSink())) {
            if (selection != null) {
                selection.setDescriptions(null);
            }
        }
        return JSONUtils.toJsonString(context);
    }

    private void checkConversationAccess(User loginUser, long projectCode, String assistant, String permission) {
        if (!aiProperties.isEnabled()) {
            throw new ServiceException(Status.AI_ASSISTANT_NOT_ENABLED);
        }
        if (!ASSISTANTS.contains(assistant)) {
            throw new ServiceException(Status.REQUEST_PARAMS_NOT_VALID_ERROR, "assistant");
        }
        projectService.checkProjectAndAuthThrowException(loginUser, projectCode, permission);
    }

    /**
     * The conversation must belong to the project, so that the conversation of another project can not be read or
     * overwritten with a task code.
     */
    private Optional<AiConversation> queryConversationOfProject(User loginUser, long projectCode, long taskCode,
                                                                String assistant) {
        Optional<AiConversation> conversation = aiConversationDao.queryByTaskCode(taskCode, assistant);
        if (conversation.isPresent() && conversation.get().getProjectCode() != projectCode) {
            throw new ServiceException(Status.USER_NO_OPERATION_PROJECT_PERM, loginUser.getUserName(),
                    conversation.get().getProjectCode());
        }
        return conversation;
    }

    /**
     * Keep the allowed fields only, redact the credentials, limit the number and the length of the messages.
     */
    private List<AiConversationMessage> sanitize(User loginUser, List<AiConversationMessage> messages) {
        List<AiConversationMessage> result = new ArrayList<>();
        if (messages == null) {
            return result;
        }
        int from = Math.max(0, messages.size() - MAX_SAVED_MESSAGES);
        for (AiConversationMessage message : messages.subList(from, messages.size())) {
            if (message == null || !ROLES.contains(message.getRole())) {
                continue;
            }
            AiConversationMessage saved = new AiConversationMessage();
            saved.setRole(message.getRole());
            String content = message.getContent() == null ? "" : message.getContent();
            content = CredentialRedactor.mask(new CredentialRedactor().redactText(content));
            saved.setContent(content.length() > MAX_MESSAGE_LENGTH ? content.substring(0, MAX_MESSAGE_LENGTH)
                    : content);
            saved.setTime(message.getTime());
            saved.setNote(Boolean.TRUE.equals(message.getNote()) ? Boolean.TRUE : null);
            if ("user".equals(message.getRole())) {
                saved.setUserName(StringUtils.isBlank(message.getUserName()) ? loginUser.getUserName()
                        : StringUtils.abbreviate(message.getUserName(), 128));
            } else {
                saved.setProposalState(StringUtils.abbreviate(message.getProposalState(), 16));
                saved.setValid(message.getValid());
                saved.setFixAttempts(message.getFixAttempts());
                saved.setError(StringUtils.abbreviate(message.getError(), 1000));
                saved.setSteps(sanitizeSteps(message.getSteps()));
            }
            result.add(saved);
        }
        return result;
    }

    /**
     * The saved steps: limited in number and length, the strings are redacted.
     */
    private static List<AiConversationStep> sanitizeSteps(List<AiConversationStep> steps) {
        if (steps == null || steps.isEmpty()) {
            return null;
        }
        List<AiConversationStep> result = new ArrayList<>();
        for (AiConversationStep step : steps.subList(0, Math.min(steps.size(), MAX_SAVED_STEPS))) {
            if (step == null || StringUtils.isBlank(step.getKind())) {
                continue;
            }
            AiConversationStep saved = new AiConversationStep();
            saved.setKind(StringUtils.abbreviate(step.getKind(), 32));
            saved.setState(StringUtils.abbreviate(step.getState(), 16));
            saved.setArgs(sanitizeValues(step.getArgs()));
            saved.setResult(sanitizeValues(step.getResult()));
            saved.setMillis(step.getMillis());
            result.add(saved);
        }
        return result;
    }

    private static Map<String, Object> sanitizeValues(Map<String, Object> values) {
        if (values == null) {
            return null;
        }
        Map<String, Object> result = new LinkedHashMap<>();
        values.entrySet().stream().limit(10).forEach(entry -> {
            Object value = entry.getValue();
            if (value instanceof Number || value instanceof Boolean) {
                result.put(StringUtils.abbreviate(entry.getKey(), 32), value);
            } else if (value != null) {
                String text = CredentialRedactor.mask(new CredentialRedactor().redactText(String.valueOf(value)));
                result.put(StringUtils.abbreviate(entry.getKey(), 32), StringUtils.abbreviate(text, 300));
            }
        });
        return result;
    }

    @Override
    public ScheduleSuggestionVO suggestSchedule(User loginUser, ScheduleSuggestRequest request) {
        ScheduleAssistant assistant = scheduleAssistant.getIfAvailable();
        if (!aiProperties.isEnabled() || assistant == null) {
            throw new ServiceException(Status.AI_ASSISTANT_NOT_ENABLED);
        }
        String text = request.getText() == null ? "" : request.getText().trim();
        if (text.isEmpty()) {
            throw new ServiceException(Status.AI_ASSISTANT_INPUT_EMPTY);
        }
        if (text.length() > MAX_SCHEDULE_TEXT) {
            text = text.substring(0, MAX_SCHEDULE_TEXT);
        }
        acquire(loginUser);
        ZoneId zone = zone(request.getTimezoneId()).orElse(ZoneId.systemDefault());
        ZonedDateTime now = ZonedDateTime.now(zone);
        String language = LocaleContextHolder.getLocale().getLanguage().startsWith("zh") ? "zh" : "en";
        ScheduleAssistant.Request assistantRequest = new ScheduleAssistant.Request(text, zone.getId(),
                request.getCrontab(), request.getStartTime(), request.getEndTime(), language, now);
        ScheduleAssistant.Suggestion suggestion;
        try {
            suggestion = assistant.suggest(assistantRequest, value -> scheduleError(value, request, zone));
        } catch (IllegalStateException e) {
            throw new ServiceException(Status.AI_SCHEDULE_FAILED, e.getMessage());
        } catch (RuntimeException e) {
            log.warn("The AI assistant failed to suggest a schedule", e);
            throw new ServiceException(Status.AI_SCHEDULE_FAILED, e.getMessage() == null
                    ? e.getClass().getSimpleName()
                    : e.getMessage());
        }
        ScheduleSuggestionVO vo = new ScheduleSuggestionVO();
        vo.setQuestion(suggestion.question());
        vo.setDescription(suggestion.description());
        if (suggestion.question() != null) {
            return vo;
        }
        vo.setCrontab(sevenFields(suggestion.crontab()));
        vo.setStartTime(suggestion.startTime());
        vo.setEndTime(suggestion.endTime());
        vo.setTimezoneId(suggestion.timezoneId());
        ZoneId scheduleZone = zone(suggestion.timezoneId()).orElse(zone);
        try {
            vo.setNextTimes(nextTimes(vo.getCrontab(), effectiveStart(suggestion, request, scheduleZone),
                    effectiveEnd(suggestion, request, scheduleZone), scheduleZone));
        } catch (CronParseException e) {
            throw new ServiceException(Status.AI_SCHEDULE_FAILED, e.getMessage());
        }
        return vo;
    }

    /**
     * @return why the suggestion can not be used, null when it can
     */
    private static String scheduleError(ScheduleAssistant.Suggestion suggestion, ScheduleSuggestRequest request,
                                        ZoneId zone) {
        String crontab = sevenFields(suggestion.crontab());
        if (!CronUtils.isValidExpression(crontab)) {
            return "crontab `" + suggestion.crontab() + "` is not a valid Quartz expression with 7 fields";
        }
        if (suggestion.timezoneId() != null && !zone(suggestion.timezoneId()).isPresent()) {
            return "timezoneId `" + suggestion.timezoneId() + "` is not an IANA timezone id";
        }
        ZoneId scheduleZone = zone(suggestion.timezoneId()).orElse(zone);
        for (String time : new String[]{suggestion.startTime(), suggestion.endTime()}) {
            if (time != null && !parseTime(time, scheduleZone).isPresent()) {
                return "`" + time + "` is not a time yyyy-MM-dd HH:mm:ss";
            }
        }
        ZonedDateTime start = effectiveStart(suggestion, request, scheduleZone);
        ZonedDateTime end = effectiveEnd(suggestion, request, scheduleZone);
        if (!start.isBefore(end)) {
            return "the start time must be before the end time";
        }
        try {
            if (nextTimes(crontab, start, end, scheduleZone).isEmpty()) {
                return "the schedule never runs between the start time and the end time";
            }
        } catch (CronParseException e) {
            return "crontab `" + suggestion.crontab() + "` can not be parsed: " + e.getMessage();
        }
        return null;
    }

    /**
     * The year field is optional in Quartz, the form uses 7 fields.
     */
    private static String sevenFields(String crontab) {
        String value = crontab == null ? "" : crontab.trim().replaceAll("\\s+", " ");
        return value.split(" ").length == 6 ? value + " *" : value;
    }

    private static ZonedDateTime effectiveStart(ScheduleAssistant.Suggestion suggestion,
                                                ScheduleSuggestRequest request, ZoneId zone) {
        String start = suggestion.startTime() != null ? suggestion.startTime() : request.getStartTime();
        return parseTime(start, zone).orElse(ZonedDateTime.now(zone));
    }

    private static ZonedDateTime effectiveEnd(ScheduleAssistant.Suggestion suggestion, ScheduleSuggestRequest request,
                                              ZoneId zone) {
        String end = suggestion.endTime() != null ? suggestion.endTime() : request.getEndTime();
        return parseTime(end, zone).orElse(ZonedDateTime.now(zone).plusYears(100));
    }

    /**
     * As the preview of the schedules: from now or the start time, at most until the end time.
     */
    private static List<String> nextTimes(String crontab, ZonedDateTime start, ZonedDateTime end,
                                          ZoneId zone) throws CronParseException {
        ZonedDateTime now = ZonedDateTime.now(zone);
        ZonedDateTime from = now.isAfter(start) ? now : start;
        return CronUtils.getSelfFireDateList(from, end, CronUtils.parse2Cron(crontab),
                Constants.PREVIEW_SCHEDULE_EXECUTE_COUNT).stream()
                .map(time -> time.format(SCHEDULE_TIME))
                .collect(Collectors.toList());
    }

    private static Optional<ZonedDateTime> parseTime(String time, ZoneId zone) {
        if (time == null || time.trim().isEmpty()) {
            return Optional.empty();
        }
        try {
            return Optional.of(LocalDateTime.parse(time.trim(), SCHEDULE_TIME).atZone(zone));
        } catch (DateTimeParseException e) {
            return Optional.empty();
        }
    }

    private static Optional<ZoneId> zone(String timezoneId) {
        if (timezoneId == null || timezoneId.trim().isEmpty()) {
            return Optional.empty();
        }
        try {
            return Optional.of(ZoneId.of(timezoneId.trim()));
        } catch (DateTimeException e) {
            return Optional.empty();
        }
    }

    /**
     * Sliding window rate limit per user.
     */
    private void acquire(User loginUser) {
        int limit = aiProperties.getRateLimitPerUserPerMinute();
        if (limit <= 0) {
            return;
        }
        Deque<Long> times = requestTimes.asMap().computeIfAbsent(loginUser.getId(), key -> new LinkedList<>());
        synchronized (times) {
            long now = System.currentTimeMillis();
            while (!times.isEmpty() && now - times.peekFirst() > RATE_LIMIT_WINDOW_MILLIS) {
                times.pollFirst();
            }
            if (times.size() >= limit) {
                throw new ServiceException(Status.AI_ASSISTANT_RATE_LIMITED);
            }
            times.addLast(now);
        }
    }

    @PreDestroy
    public void close() {
        executor.shutdownNow();
        turns.close();
    }

    /**
     * Sends the agent events as server-sent events with json data.
     */
    public static class SseEventListener implements AgentEventListener {

        private final SeatunnelChatTurns.ChatTurn turn;
        private volatile SeatunnelProposal proposal;

        public SseEventListener(SeatunnelChatTurns.ChatTurn turn) {
            this.turn = turn;
        }

        @Override
        public void onDelta(String text) {
            send("delta", Map.of("text", text));
        }

        @Override
        public void onStatus(String status, String detail) {
            send("status", statusData(status, detail));
        }

        @Override
        public void onProposal(SeatunnelProposal proposal) {
            this.proposal = proposal;
            Map<String, Object> data = new LinkedHashMap<>();
            data.put("script", proposal.script());
            data.put("explanation", proposal.explanation());
            data.put("valid", proposal.valid());
            data.put("fixAttempts", proposal.fixAttempts());
            List<Map<String, Object>> validations = new ArrayList<>();
            for (ValidationResult result : Arrays.asList(proposal.localValidation(), proposal.engineValidation())) {
                Map<String, Object> validation = new LinkedHashMap<>();
                validation.put("stage", result.stage());
                validation.put("skipped", result.skipped());
                validation.put("skipReason", result.skipReason());
                validation.put("valid", result.valid());
                List<Map<String, String>> issues = new ArrayList<>();
                for (ValidationIssue issue : result.issues()) {
                    Map<String, String> item = new LinkedHashMap<>();
                    item.put("level", issue.level().name());
                    item.put("location", issue.location());
                    item.put("message", issue.message());
                    issues.add(item);
                }
                validation.put("issues", issues);
                validations.add(validation);
            }
            data.put("validations", validations);
            send("proposal", data);
        }

        @Override
        public void onHttpResponse(HttpResponseSample sample) {
            Map<String, Object> data = new LinkedHashMap<>();
            data.put("target", sample.target());
            data.put("status", sample.status());
            data.put("contentType", sample.contentType());
            data.put("size", sample.size());
            data.put("truncated", sample.truncated());
            data.put("body", sample.body());
            send("http_response", data);
        }

        @Override
        public void onStepStart(AgentStep step) {
            send("step", step(step));
        }

        @Override
        public void onStepEnd(AgentStep step) {
            send("step_end", step(step));
        }

        private static Map<String, Object> step(AgentStep step) {
            Map<String, Object> data = new LinkedHashMap<>();
            data.put("id", step.id());
            data.put("kind", step.kind());
            data.put("state", step.state());
            data.put("args", step.args());
            data.put("result", step.result());
            data.put("details", step.details());
            data.put("millis", step.millis());
            return data;
        }

        @Override
        public void onSample(DataSample sample) {
            Map<String, Object> data = new LinkedHashMap<>();
            data.put("title", sample.title());
            data.put("samples", sample.samples());
            send("sample", data);
        }

        @Override
        public void onDone(String assistantMessage) {
            send("done", Map.of("message", assistantMessage == null ? "" : assistantMessage));
        }

        @Override
        public void onError(String message) {
            send("error", Map.of("message", message == null ? "" : message));
        }

        private void send(String name, Object data) {
            if (turn.isCancelled()) {
                return;
            }
            // kept for a browser that reconnects
            turn.publish(name, data);
        }
    }
}
