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

package org.apache.dolphinscheduler.ai.schedule;

import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.Deque;
import java.util.LinkedList;
import java.util.List;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import dev.langchain4j.data.message.AiMessage;
import dev.langchain4j.data.message.ChatMessage;
import dev.langchain4j.data.message.SystemMessage;
import dev.langchain4j.data.message.UserMessage;
import dev.langchain4j.model.chat.ChatModel;
import dev.langchain4j.model.chat.request.ChatRequest;
import dev.langchain4j.model.chat.response.ChatResponse;

public class ScheduleAssistantTest {

    static class ScriptedModel implements ChatModel {

        final Deque<String> replies = new LinkedList<>();
        final List<List<ChatMessage>> requests = new ArrayList<>();

        @Override
        public ChatResponse doChat(ChatRequest request) {
            requests.add(new ArrayList<>(request.messages()));
            return ChatResponse.builder().aiMessage(AiMessage.from(replies.removeFirst())).build();
        }
    }

    private static final ZonedDateTime NOW = ZonedDateTime.of(2026, 10, 18, 14, 30, 0, 0,
            ZoneId.of("Asia/Shanghai"));

    private static ScheduleAssistant.Request request(String text, String crontab) {
        return new ScheduleAssistant.Request(text, "Asia/Shanghai", crontab, "2026-10-18 00:00:00",
                "2126-10-18 00:00:00", "zh", NOW);
    }

    /**
     * Valid when the expression has 7 fields
     */
    private static String validate(ScheduleAssistant.Suggestion suggestion) {
        return suggestion.crontab().split(" ").length == 7 ? null : "the crontab must have 7 fields";
    }

    @Test
    public void testSuggestionInACodeBlock() {
        ScriptedModel model = new ScriptedModel();
        model.replies.add("```json\n{\"crontab\":\"0 0 9 ? * MON-FRI *\",\"startTime\":\"2026-10-19 00:00:00\","
                + "\"endTime\":\"2026-12-31 23:59:59\",\"timezoneId\":\"Asia/Shanghai\","
                + "\"description\":\"每周一至周五 09:00 执行\",\"question\":null}\n```");
        ScheduleAssistant.Suggestion suggestion = new ScheduleAssistant(model)
                .suggest(request("每个工作日早上9点，北京时间，从下周一开始到年底", ""), ScheduleAssistantTest::validate);
        Assertions.assertEquals("0 0 9 ? * MON-FRI *", suggestion.crontab());
        Assertions.assertEquals("2026-10-19 00:00:00", suggestion.startTime());
        Assertions.assertEquals("2026-12-31 23:59:59", suggestion.endTime());
        Assertions.assertEquals("Asia/Shanghai", suggestion.timezoneId());
        Assertions.assertNull(suggestion.question());
        // The current time with the weekday, for "next Monday"
        String user = ((UserMessage) model.requests.get(0).get(1)).singleText();
        Assertions.assertTrue(user.contains("Current time: 2026-10-18 14:30:00 Sunday (Asia/Shanghai)"), user);
        Assertions.assertTrue(user.contains("Current schedule: none"), user);
        Assertions.assertTrue(((SystemMessage) model.requests.get(0).get(0)).text().contains("Chinese"));
    }

    @Test
    public void testInvalidResultFixed() {
        ScriptedModel model = new ScriptedModel();
        model.replies.add("{\"crontab\":\"0 10 * * *\",\"description\":\"每天 10 点\"}");
        model.replies.add("{\"crontab\":\"0 0 10 * * ? *\",\"startTime\":null,\"endTime\":\"null\","
                + "\"description\":\"每天 10:00 执行\"}");
        ScheduleAssistant.Suggestion suggestion = new ScheduleAssistant(model)
                .suggest(request("改成每天10点", "0 0 9 * * ? *"), ScheduleAssistantTest::validate);
        Assertions.assertEquals("0 0 10 * * ? *", suggestion.crontab());
        Assertions.assertNull(suggestion.startTime());
        Assertions.assertNull(suggestion.endTime());
        Assertions.assertEquals(2, model.requests.size());
        List<ChatMessage> fix = model.requests.get(1);
        Assertions.assertTrue(((UserMessage) fix.get(fix.size() - 1)).singleText()
                .contains("the crontab must have 7 fields"));
        Assertions.assertTrue(((UserMessage) model.requests.get(0).get(1)).singleText()
                .contains("Current schedule: crontab `0 0 9 * * ? *`"));
    }

    @Test
    public void testQuestionAndFailure() {
        ScriptedModel model = new ScriptedModel();
        model.replies.add("{\"crontab\":null,\"question\":\"请问多久执行一次？\"}");
        ScheduleAssistant.Suggestion question = new ScheduleAssistant(model)
                .suggest(request("每隔一段时间跑一下", ""), ScheduleAssistantTest::validate);
        Assertions.assertEquals("请问多久执行一次？", question.question());
        Assertions.assertNull(question.crontab());

        ScriptedModel bad = new ScriptedModel();
        for (int i = 0; i < ScheduleAssistant.MAX_ATTEMPTS; i++) {
            bad.replies.add("not json");
        }
        IllegalStateException error = Assertions.assertThrows(IllegalStateException.class,
                () -> new ScheduleAssistant(bad).suggest(request("每天", ""), ScheduleAssistantTest::validate));
        Assertions.assertTrue(error.getMessage().contains("not a JSON object"), error.getMessage());
        Assertions.assertEquals(ScheduleAssistant.MAX_ATTEMPTS, bad.requests.size());
    }

    @Test
    public void testEnglish() {
        ScriptedModel model = new ScriptedModel();
        model.replies.add("{\"crontab\":\"0 0/15 * * * ? *\",\"description\":\"Every 15 minutes\"}");
        new ScheduleAssistant(model).suggest(new ScheduleAssistant.Request("every 15 minutes", "UTC", "", null, null,
                "en", NOW), ScheduleAssistantTest::validate);
        Assertions.assertTrue(((SystemMessage) model.requests.get(0).get(0)).text().contains("(English)"));
    }
}
