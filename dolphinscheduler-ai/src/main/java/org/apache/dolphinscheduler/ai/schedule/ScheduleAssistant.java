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

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import dev.langchain4j.data.message.AiMessage;
import dev.langchain4j.data.message.ChatMessage;
import dev.langchain4j.data.message.SystemMessage;
import dev.langchain4j.data.message.UserMessage;
import dev.langchain4j.model.chat.ChatModel;

/**
 * Turns the description of a schedule ("every workday at 9, from next Monday to the end of the year") into a Quartz
 * cron expression, the start and end times and the timezone, with the fast model. The result is checked by the
 * caller, an invalid result is given back to the model to be fixed.
 */
public class ScheduleAssistant {

    /**
     * The first answer and the fixes.
     */
    static final int MAX_ATTEMPTS = 3;

    private static final DateTimeFormatter NOW = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss EEEE",
            Locale.ENGLISH);

    private final ChatModel model;
    private final String systemPrompt;
    private final ObjectMapper mapper = new ObjectMapper();

    public ScheduleAssistant(ChatModel model) {
        this.model = model;
        this.systemPrompt = load("/schedule/system.md");
    }

    /**
     * The description and the current settings of the form.
     *
     * @param timezoneId the timezone selected in the form, the current time is given in it
     * @param crontab    the current expression, may be empty
     * @param language   zh or en, the language of the description and the question
     */
    public record Request(String text, String timezoneId, String crontab, String startTime, String endTime,
                          String language, ZonedDateTime now) {
    }

    /**
     * The settings understood from the description, the fields not mentioned are null.
     *
     * @param question set instead of the settings when the description is not clear
     */
    public record Suggestion(String crontab, String startTime, String endTime, String timezoneId,
                             String description, String question) {
    }

    /**
     * Checks a suggestion.
     */
    @FunctionalInterface
    public interface Validator {

        /**
         * @return why the suggestion is invalid, null when valid
         */
        String validate(Suggestion suggestion);
    }

    /**
     * @throws IllegalStateException when no valid suggestion is made within {@link #MAX_ATTEMPTS}
     */
    public Suggestion suggest(Request request, Validator validator) {
        List<ChatMessage> messages = new ArrayList<>();
        messages.add(SystemMessage.from(systemPrompt.replace("{{LANGUAGE}}",
                "en".equalsIgnoreCase(request.language()) ? "English" : "Chinese")));
        messages.add(UserMessage.from(userMessage(request)));
        String error = null;
        for (int attempt = 1; attempt <= MAX_ATTEMPTS; attempt++) {
            String reply = model.chat(messages).aiMessage().text();
            Suggestion suggestion;
            try {
                suggestion = parse(reply);
                error = suggestion.question() != null ? null : validator.validate(suggestion);
            } catch (IllegalArgumentException e) {
                suggestion = null;
                error = e.getMessage();
            }
            if (error == null) {
                return suggestion;
            }
            messages.add(AiMessage.from(reply == null ? "" : reply));
            messages.add(UserMessage.from("The result is invalid: " + error
                    + ". Fix it and reply with the JSON object only."));
        }
        throw new IllegalStateException(error);
    }

    private static String userMessage(Request request) {
        StringBuilder text = new StringBuilder();
        text.append("Current time: ").append(NOW.format(request.now())).append(" (").append(request.timezoneId())
                .append(")\n");
        text.append("Current schedule: ");
        if (request.crontab() == null || request.crontab().isBlank()) {
            text.append("none\n");
        } else {
            text.append("crontab `").append(request.crontab()).append("`, from ").append(request.startTime())
                    .append(" to ").append(request.endTime()).append(", timezone ").append(request.timezoneId())
                    .append("\n");
        }
        text.append("Description: ").append(request.text());
        return text.toString();
    }

    /**
     * @throws IllegalArgumentException when the reply is not the JSON object
     */
    Suggestion parse(String reply) {
        if (reply == null) {
            throw new IllegalArgumentException("the reply is empty");
        }
        int start = reply.indexOf('{');
        int end = reply.lastIndexOf('}');
        if (start < 0 || end <= start) {
            throw new IllegalArgumentException("the reply is not a JSON object");
        }
        JsonNode node;
        try {
            node = mapper.readTree(reply.substring(start, end + 1));
        } catch (IOException e) {
            throw new IllegalArgumentException(
                    "the reply is not valid JSON: " + String.valueOf(e.getMessage()).split("\n")[0]);
        }
        Suggestion suggestion = new Suggestion(text(node, "crontab"), text(node, "startTime"), text(node, "endTime"),
                text(node, "timezoneId"), text(node, "description"), text(node, "question"));
        if (suggestion.question() == null && suggestion.crontab() == null) {
            throw new IllegalArgumentException("crontab is missing");
        }
        return suggestion;
    }

    private static String text(JsonNode node, String field) {
        JsonNode value = node.path(field);
        if (value.isMissingNode() || value.isNull()) {
            return null;
        }
        String text = value.asText().trim();
        return text.isEmpty() || text.equalsIgnoreCase("null") ? null : text;
    }

    private static String load(String resource) {
        try (InputStream inputStream = ScheduleAssistant.class.getResourceAsStream(resource)) {
            if (inputStream == null) {
                throw new IllegalStateException("Resource not found: " + resource);
            }
            return new String(inputStream.readAllBytes(), StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
