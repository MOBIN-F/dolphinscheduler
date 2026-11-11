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

package org.apache.dolphinscheduler.api.service;

import static org.apache.dolphinscheduler.api.AssertionsHelper.assertThrowsServiceException;
import static org.apache.dolphinscheduler.api.constants.ApiFuncIdentificationConstant.WORKFLOW_DEFINITION;
import static org.apache.dolphinscheduler.api.constants.ApiFuncIdentificationConstant.WORKFLOW_UPDATE;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import org.apache.dolphinscheduler.ai.config.AiProperties;
import org.apache.dolphinscheduler.ai.connection.ConnectionType;
import org.apache.dolphinscheduler.ai.connection.DescribedField;
import org.apache.dolphinscheduler.ai.connection.FieldLineage;
import org.apache.dolphinscheduler.ai.connection.ObjectDescription;
import org.apache.dolphinscheduler.ai.connection.SeatunnelConnection;
import org.apache.dolphinscheduler.ai.schedule.ScheduleAssistant;
import org.apache.dolphinscheduler.ai.seatunnel.agent.SeatunnelConfigAgent;
import org.apache.dolphinscheduler.ai.seatunnel.validation.SeatunnelEngineChecker;
import org.apache.dolphinscheduler.api.dto.ai.AiConversationMessage;
import org.apache.dolphinscheduler.api.dto.ai.AiConversationRequest;
import org.apache.dolphinscheduler.api.dto.ai.AiConversationStep;
import org.apache.dolphinscheduler.api.dto.ai.AiConversationVO;
import org.apache.dolphinscheduler.api.dto.ai.ScheduleSuggestRequest;
import org.apache.dolphinscheduler.api.dto.ai.ScheduleSuggestionVO;
import org.apache.dolphinscheduler.api.dto.ai.SeatunnelAiChatRequest;
import org.apache.dolphinscheduler.api.dto.ai.SeatunnelLineageRequest;
import org.apache.dolphinscheduler.api.dto.seatunnel.ConnectionContextRequest;
import org.apache.dolphinscheduler.api.enums.Status;
import org.apache.dolphinscheduler.api.exceptions.ServiceException;
import org.apache.dolphinscheduler.api.service.impl.AiAssistantServiceImpl;
import org.apache.dolphinscheduler.api.service.seatunnel.SeatunnelConnectionService;
import org.apache.dolphinscheduler.common.utils.JSONUtils;
import org.apache.dolphinscheduler.dao.entity.AiConversation;
import org.apache.dolphinscheduler.dao.entity.User;
import org.apache.dolphinscheduler.dao.repository.AiConversationDao;
import org.apache.dolphinscheduler.dao.repository.UserDao;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

public class AiAssistantServiceTest {

    private final AiProperties properties = new AiProperties();
    private final SeatunnelConfigAgent agent = mock(SeatunnelConfigAgent.class);
    private final ProjectService projectService = mock(ProjectService.class);
    private final AiConversationDao conversationDao = mock(AiConversationDao.class);
    private final UserDao userDao = mock(UserDao.class);
    private final SeatunnelConnectionService connectionService = mock(SeatunnelConnectionService.class);
    private final ScheduleAssistant scheduleAssistant = mock(ScheduleAssistant.class);
    private AiAssistantServiceImpl service;
    private final User user = new User();

    @SuppressWarnings("unchecked")
    @BeforeEach
    public void setUp() {
        ObjectProvider<SeatunnelConfigAgent> agentProvider = mock(ObjectProvider.class);
        when(agentProvider.getIfAvailable()).thenReturn(agent);
        ObjectProvider<SeatunnelEngineChecker> checkerProvider = mock(ObjectProvider.class);
        when(connectionService.resolve(any(), any(), any()))
                .thenReturn(new SeatunnelConnectionService.ResolvedContext(new ArrayList<>(), new HashMap<>()));
        ObjectProvider<ScheduleAssistant> scheduleProvider = mock(ObjectProvider.class);
        when(scheduleProvider.getIfAvailable()).thenReturn(scheduleAssistant);
        service = new AiAssistantServiceImpl(properties, agentProvider, checkerProvider, projectService,
                conversationDao, userDao, connectionService, scheduleProvider);
        user.setId(1);
        user.setUserName("admin");
    }

    private SeatunnelAiChatRequest request(String input) {
        SeatunnelAiChatRequest request = new SeatunnelAiChatRequest();
        request.setProjectCode(100L);
        request.setUserInput(input);
        return request;
    }

    @Test
    public void testLineage() {
        // the assistant does not need to be enabled, the user only needs to read the project
        SeatunnelLineageRequest request = new SeatunnelLineageRequest();
        request.setProjectCode(100L);
        request.setTaskCode(7L);
        request.setScript("source { FakeSource { plugin_output = \"t\", schema = { fields { id = bigint } } } }\n"
                + "sink { Console { plugin_input = \"t\" } }");
        request.setConnections(new ConnectionContextRequest());
        FieldLineage lineage = service.seatunnelLineage(user, request);
        Assertions.assertEquals(1, lineage.sinks().size());
        Assertions.assertEquals("id", lineage.sinks().get(0).columns().get(0).column());
        Assertions.assertEquals("FakeSource", lineage.sinks().get(0).columns().get(0).source().plugin());
        verify(projectService).checkProjectAndAuthThrowException(eq(user), eq(100L), eq(WORKFLOW_DEFINITION));
        verify(connectionService).resolve(eq(user), any(), eq(7L));
        // an empty script: nothing, the connections are not resolved
        request.setScript(" ");
        Assertions.assertEquals(0, service.seatunnelLineage(user, request).sinks().size());
        verify(connectionService, times(1)).resolve(any(), any(), any());
    }

    @Test
    public void testLineageReadsTheTableOfTheSink() {
        // a sink which references a registered connection: its table is read, all its columns are listed
        SeatunnelConnection pg = new SeatunnelConnection("pg", "PG", ConnectionType.POSTGRESQL,
                Map.of("host", "pg", "port", "5432", "database", "dw", "username", "u"), Map.of("password", "p"));
        when(connectionService.allConnections()).thenReturn(List.of(pg));
        when(connectionService.describe(any(), eq("pg"), eq("public.t"))).thenReturn(new ObjectDescription(
                "public.t", "table", List.of(
                        new DescribedField("id", "int8", false, true, "", ""),
                        new DescribedField("created_at", "timestamp", true, false, "", "", true),
                        new DescribedField("remark", "varchar", true, false, "", "")),
                null, "", List.of()));
        SeatunnelLineageRequest request = new SeatunnelLineageRequest();
        request.setProjectCode(100L);
        request.setScript("source { FakeSource { plugin_output = \"t\", schema = { fields { id = bigint } } } }\n"
                + "sink { Jdbc { plugin_input = \"t\", url = \"jdbc:postgresql://pg:5432/dw\", "
                + "password = \"${stconn.pg.password}\", query = \"insert into public.t (id) values (?)\" } }");
        FieldLineage.SinkLineage sink = service.seatunnelLineage(user, request).sinks().get(0);
        Assertions.assertTrue(sink.existingTable());
        Assertions.assertEquals(List.of("id", "created_at", "remark"), sink.columns().stream()
                .map(FieldLineage.ColumnMapping::column).collect(Collectors.toList()));
        Assertions.assertEquals(FieldLineage.Status.DEFAULTED, sink.columns().get(1).status());
        Assertions.assertEquals(FieldLineage.Status.MISSING_OPTIONAL, sink.columns().get(2).status());
        // read once while the user edits the script
        service.seatunnelLineage(user, request);
        verify(connectionService, times(1)).describe(any(), eq("pg"), eq("public.t"));
        // a table which can not be read: told in the notes, the fields reaching the sink are listed
        request.setScript(request.getScript().replace("public.t", "public.u"));
        when(connectionService.describe(any(), eq("pg"), eq("public.u")))
                .thenThrow(new ServiceException(Status.SEATUNNEL_CONNECTION_NOT_AUTHORIZED, "pg"));
        FieldLineage lineage = service.seatunnelLineage(user, request);
        Assertions.assertFalse(lineage.sinks().get(0).existingTable());
        Assertions.assertTrue(lineage.notes().stream().anyMatch(note -> note.contains("the columns of public.u can "
                + "not be read with the connection pg")), lineage.notes().toString());
    }

    @Test
    public void testDisabled() {
        assertThrowsServiceException(Status.AI_ASSISTANT_NOT_ENABLED, () -> service.seatunnelChat(user, request("hi")));
        Assertions.assertEquals(false, service.status().get("enabled"));
    }

    @Test
    public void testEmptyInput() {
        properties.setEnabled(true);
        assertThrowsServiceException(Status.AI_ASSISTANT_INPUT_EMPTY, () -> service.seatunnelChat(user, request(" ")));
    }

    @Test
    public void testPermissionAndRateLimit() {
        properties.setEnabled(true);
        properties.setRateLimitPerUserPerMinute(2);
        Assertions.assertNotNull(service.seatunnelChat(user, request("a")));
        Assertions.assertNotNull(service.seatunnelChat(user, request("b")));
        assertThrowsServiceException(Status.AI_ASSISTANT_RATE_LIMITED, () -> service.seatunnelChat(user, request("c")));
        verify(projectService, times(3)).checkProjectAndAuthThrowException(eq(user), eq(100L),
                eq(WORKFLOW_UPDATE));
        // Another user has its own quota
        User other = new User();
        other.setId(2);
        Assertions.assertNotNull(service.seatunnelChat(other, request("a")));
    }

    @Test
    public void testResumeAndCancelOnlyTheTurnsOfTheUser() {
        properties.setEnabled(true);
        assertThrowsServiceException(Status.AI_ASSISTANT_TURN_NOT_FOUND,
                () -> service.resumeSeatunnelChat(user, "unknown", 0));
        Assertions.assertDoesNotThrow(() -> service.cancelSeatunnelChat(user, "unknown"));
        properties.setEnabled(false);
        assertThrowsServiceException(Status.AI_ASSISTANT_NOT_ENABLED,
                () -> service.resumeSeatunnelChat(user, "unknown", 0));
    }

    private static AiConversationMessage message(String role, String content) {
        AiConversationMessage message = new AiConversationMessage();
        message.setRole(role);
        message.setContent(content);
        return message;
    }

    @Test
    public void testConversationDisabledOrInvalidAssistant() {
        assertThrowsServiceException(Status.AI_ASSISTANT_NOT_ENABLED,
                () -> service.queryConversation(user, 100L, 1L, "seatunnel"));
        properties.setEnabled(true);
        assertThrowsServiceException(Status.REQUEST_PARAMS_NOT_VALID_ERROR,
                () -> service.queryConversation(user, 100L, 1L, "unknown"));
    }

    @Test
    public void testSaveConversationRedactsAndLimits() {
        properties.setEnabled(true);
        when(conversationDao.queryByTaskCode(1L, "seatunnel")).thenReturn(Optional.empty());
        List<AiConversationMessage> messages = new ArrayList<>();
        for (int i = 0; i < 210; i++) {
            messages.add(message("assistant", "reply " + i));
        }
        messages.add(message("user", "密码是 S3cret!"));
        messages.add(message("system", "ignored"));
        AiConversationRequest request = new AiConversationRequest();
        request.setProjectCode(100L);
        request.setTaskCode(1L);
        request.setAssistant("seatunnel");
        request.setMessages(messages);

        service.saveConversation(user, request);

        verify(projectService).checkProjectAndAuthThrowException(eq(user), eq(100L), eq(WORKFLOW_UPDATE));
        ArgumentCaptor<AiConversation> captor = ArgumentCaptor.forClass(AiConversation.class);
        verify(conversationDao).upsert(captor.capture());
        AiConversation saved = captor.getValue();
        Assertions.assertEquals(1, saved.getUpdateUser());
        Assertions.assertFalse(saved.getMessages().contains("S3cret!"), saved.getMessages());
        Assertions.assertTrue(saved.getMessages().contains("******"), saved.getMessages());
        Assertions.assertFalse(saved.getMessages().contains("ignored"), saved.getMessages());
        List<?> savedMessages = JSONUtils.parseObject(saved.getMessages(), List.class);
        Assertions.assertEquals(199, savedMessages.size());
        Assertions.assertTrue(saved.getMessages().contains("\"userName\":\"admin\""), saved.getMessages());
    }

    @Test
    public void testConversationOfAnotherProjectIsRejected() {
        properties.setEnabled(true);
        when(conversationDao.queryByTaskCode(1L, "seatunnel")).thenReturn(Optional.of(
                AiConversation.builder().taskCode(1L).projectCode(999L).assistant("seatunnel").messages("[]")
                        .build()));
        assertThrowsServiceException(Status.USER_NO_OPERATION_PROJECT_PERM,
                () -> service.queryConversation(user, 100L, 1L, "seatunnel"));
        assertThrowsServiceException(Status.USER_NO_OPERATION_PROJECT_PERM,
                () -> service.deleteConversation(user, 100L, 1L, "seatunnel"));
    }

    @Test
    public void testSavedStepsAreLimitedAndRedacted() {
        properties.setEnabled(true);
        when(conversationDao.queryByTaskCode(1L, "seatunnel")).thenReturn(Optional.empty());
        List<AiConversationStep> steps = new ArrayList<>();
        for (int i = 0; i < 70; i++) {
            AiConversationStep step = new AiConversationStep();
            step.setKind("describe");
            step.setState("error");
            step.setArgs(java.util.Collections.singletonMap("target", "kafka_dev / orders"));
            step.setResult(java.util.Collections.singletonMap("message", "login failed, password is S3cret!"));
            step.setMillis(12L);
            steps.add(step);
        }
        AiConversationMessage reply = message("assistant", "done");
        reply.setSteps(steps);
        AiConversationRequest request = new AiConversationRequest();
        request.setProjectCode(100L);
        request.setTaskCode(1L);
        request.setAssistant("seatunnel");
        request.setMessages(new ArrayList<>(java.util.Collections.singletonList(reply)));

        service.saveConversation(user, request);

        ArgumentCaptor<AiConversation> captor = ArgumentCaptor.forClass(AiConversation.class);
        verify(conversationDao).upsert(captor.capture());
        String saved = captor.getValue().getMessages();
        Assertions.assertFalse(saved.contains("S3cret!"), saved);
        Assertions.assertTrue(saved.contains("kafka_dev / orders"), saved);
        List<AiConversationMessage> messages = JSONUtils.parseObject(saved,
                new com.fasterxml.jackson.core.type.TypeReference<List<AiConversationMessage>>() {
                });
        Assertions.assertEquals(60, messages.get(0).getSteps().size());
    }

    @Test
    public void testQueryAndDeleteConversation() {
        properties.setEnabled(true);
        when(conversationDao.queryByTaskCode(1L, "seatunnel")).thenReturn(Optional.empty());
        Assertions.assertTrue(service.queryConversation(user, 100L, 1L, "seatunnel").getMessages().isEmpty());

        User other = new User();
        other.setUserName("other");
        when(userDao.queryById(2)).thenReturn(other);
        when(conversationDao.queryByTaskCode(1L, "seatunnel")).thenReturn(Optional.of(
                AiConversation.builder().taskCode(1L).projectCode(100L).assistant("seatunnel")
                        .messages("[{\"role\":\"user\",\"content\":\"hi\",\"userName\":\"other\"}]")
                        .updateUser(2).build()));
        AiConversationVO conversation = service.queryConversation(user, 100L, 1L, "seatunnel");
        Assertions.assertEquals(1, conversation.getMessages().size());
        Assertions.assertEquals("other", conversation.getUpdateUserName());

        service.deleteConversation(user, 100L, 1L, "seatunnel");
        verify(conversationDao).deleteByTaskCode(1L, "seatunnel");
        // Reading only needs the view permission (read-only task view), deleting needs the edit permission
        verify(projectService, times(2)).checkProjectAndAuthThrowException(eq(user), eq(100L),
                eq(WORKFLOW_DEFINITION));
        verify(projectService).checkProjectAndAuthThrowException(eq(user), eq(100L), eq(WORKFLOW_UPDATE));
    }

    private static String text(SseEmitter.SseEventBuilder event) {
        return event.build().stream().map(data -> String.valueOf(data.getData())).collect(Collectors.joining());
    }

    private ScheduleSuggestRequest scheduleRequest(String text) {
        ScheduleSuggestRequest request = new ScheduleSuggestRequest();
        request.setText(text);
        request.setTimezoneId("Asia/Shanghai");
        request.setStartTime("2026-01-01 00:00:00");
        request.setEndTime("2126-01-01 00:00:00");
        return request;
    }

    @Test
    public void testSuggestSchedule() {
        assertThrowsServiceException(Status.AI_ASSISTANT_NOT_ENABLED,
                () -> service.suggestSchedule(user, scheduleRequest("每天9点")));
        properties.setEnabled(true);
        assertThrowsServiceException(Status.AI_ASSISTANT_INPUT_EMPTY,
                () -> service.suggestSchedule(user, scheduleRequest("  ")));

        // A 6 fields expression gets the year, the execution times are computed in the timezone of the suggestion
        when(scheduleAssistant.suggest(any(), any())).thenReturn(new ScheduleAssistant.Suggestion(
                "0 0 9 ? * MON-FRI", null, null, "UTC", "每周一至周五 09:00 执行", null));
        ScheduleSuggestionVO suggestion = service.suggestSchedule(user, scheduleRequest("工作日9点，UTC"));
        Assertions.assertEquals("0 0 9 ? * MON-FRI *", suggestion.getCrontab());
        Assertions.assertEquals("UTC", suggestion.getTimezoneId());
        Assertions.assertNull(suggestion.getStartTime());
        Assertions.assertEquals(5, suggestion.getNextTimes().size());
        Assertions.assertTrue(suggestion.getNextTimes().stream().allMatch(time -> time.endsWith(" 09:00:00")),
                suggestion.getNextTimes().toString());

        ArgumentCaptor<ScheduleAssistant.Validator> validator =
                ArgumentCaptor.forClass(ScheduleAssistant.Validator.class);
        ArgumentCaptor<ScheduleAssistant.Request> request = ArgumentCaptor.forClass(ScheduleAssistant.Request.class);
        verify(scheduleAssistant).suggest(request.capture(), validator.capture());
        Assertions.assertEquals("Asia/Shanghai", request.getValue().timezoneId());
        Assertions.assertEquals("工作日9点，UTC", request.getValue().text());
        ScheduleAssistant.Validator check = validator.getValue();
        Assertions.assertNull(check.validate(new ScheduleAssistant.Suggestion("0 0 2 * * ? *", null, null, null,
                "", null)));
        Assertions.assertTrue(check.validate(new ScheduleAssistant.Suggestion("0 2 * *", null, null, null, "", null))
                .contains("not a valid Quartz expression"));
        Assertions.assertTrue(check.validate(new ScheduleAssistant.Suggestion("0 0 2 * * ? *", null, null,
                "Beijing", "", null)).contains("not an IANA timezone"));
        Assertions.assertTrue(check.validate(new ScheduleAssistant.Suggestion("0 0 2 * * ? *", "2026-12-31",
                null, null, "", null)).contains("is not a time"));
        Assertions.assertTrue(check.validate(new ScheduleAssistant.Suggestion("0 0 2 * * ? *",
                "2127-01-01 00:00:00", null, null, "", null)).contains("start time must be before"));
        Assertions.assertTrue(check.validate(new ScheduleAssistant.Suggestion("0 0 2 * * ? 2020", null, null, null,
                "", null)).contains("never runs"));

        // A question is returned as it is
        when(scheduleAssistant.suggest(any(), any())).thenReturn(new ScheduleAssistant.Suggestion(null, null, null,
                null, null, "多久执行一次？"));
        ScheduleSuggestionVO question = service.suggestSchedule(user, scheduleRequest("偶尔跑一下"));
        Assertions.assertEquals("多久执行一次？", question.getQuestion());
        Assertions.assertNull(question.getCrontab());

        when(scheduleAssistant.suggest(any(), any())).thenThrow(new IllegalStateException("crontab is missing"));
        assertThrowsServiceException(Status.AI_SCHEDULE_FAILED,
                () -> service.suggestSchedule(user, scheduleRequest("每天")));
    }
}
