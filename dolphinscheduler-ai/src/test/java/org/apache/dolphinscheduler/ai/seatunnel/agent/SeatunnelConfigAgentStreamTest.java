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

package org.apache.dolphinscheduler.ai.seatunnel.agent;

import org.apache.dolphinscheduler.ai.seatunnel.metadata.ConnectorMetadataRepository;
import org.apache.dolphinscheduler.ai.seatunnel.validation.HoconValidator;
import org.apache.dolphinscheduler.ai.seatunnel.validation.SeatunnelEngineChecker;

import software.amazon.awssdk.core.exception.SdkServiceException;

import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Deque;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import dev.langchain4j.data.message.AiMessage;
import dev.langchain4j.data.message.ChatMessage;
import dev.langchain4j.data.message.UserMessage;
import dev.langchain4j.model.chat.ChatModel;
import dev.langchain4j.model.chat.StreamingChatModel;
import dev.langchain4j.model.chat.request.ChatRequest;
import dev.langchain4j.model.chat.response.ChatResponse;
import dev.langchain4j.model.chat.response.StreamingChatResponseHandler;
import dev.langchain4j.model.output.FinishReason;

/**
 * The calls of the model: a reply cut by the token limit is continued, the model may be slow while it sends
 * something, a call that failed before any output is retried.
 */
public class SeatunnelConfigAgentStreamTest {

    private static final String CONFIG = "env { job.mode = \"BATCH\" }\n"
            + "source { Jdbc { url = \"jdbc:mysql://h:3306/db\", driver = \"com.mysql.cj.jdbc.Driver\", "
            + "username = \"root\", password = \"p\", query = \"select * from t\", plugin_output = \"t\" } }\n"
            + "sink { Console { plugin_input = \"t\" } }";

    /**
     * Each call of the model runs the next scripted behaviour
     */
    static class Model implements StreamingChatModel {

        final Deque<Consumer<StreamingChatResponseHandler>> calls = new LinkedList<>();
        final List<List<ChatMessage>> requests = new ArrayList<>();

        @Override
        public void chat(ChatRequest request, StreamingChatResponseHandler handler) {
            requests.add(new ArrayList<>(request.messages()));
            calls.removeFirst().accept(handler);
        }

        Model reply(String text, FinishReason finishReason) {
            calls.add(handler -> {
                handler.onPartialResponse(text);
                handler.onCompleteResponse(ChatResponse.builder().aiMessage(AiMessage.from(text))
                        .finishReason(finishReason).build());
            });
            return this;
        }
    }

    /** Named like the exception of Bedrock */
    static class ThrottlingException extends RuntimeException {

        ThrottlingException(String message) {
            super(message);
        }
    }

    private static SeatunnelConfigAgent agent(Model model, Duration idleTimeout) {
        ConnectorMetadataRepository repository = ConnectorMetadataRepository.load("", "2.3.13");
        return new SeatunnelConfigAgent(model, (ChatModel) null, 4096, idleTimeout, repository,
                new HoconValidator(repository), new SeatunnelEngineChecker("", Duration.ofSeconds(10)), 3)
                        .withRetryBackoff(10, 10);
    }

    private static RecordingListener chat(SeatunnelConfigAgent agent) {
        RecordingListener listener = new RecordingListener();
        agent.chat(new SeatunnelChatRequest(List.of(), "sync t from mysql", "", Map.of("startupScript",
                "seatunnel.sh")), listener, () -> false);
        return listener;
    }

    @Test
    public void testContinueAReplyCutByTheTokenLimit() {
        String reply = "Here is the config:\n```hocon\n" + CONFIG + "\n```\nIt reads table t.";
        int cut = reply.indexOf("query");
        Model model = new Model().reply(reply.substring(0, cut), FinishReason.LENGTH)
                .reply(reply.substring(cut), FinishReason.STOP);

        RecordingListener listener = chat(agent(model, Duration.ofSeconds(10)));
        Assertions.assertNull(listener.error);
        Assertions.assertNotNull(listener.proposal, listener.done);
        Assertions.assertTrue(listener.proposal.valid(), listener.proposal.localValidation().describe());
        Assertions.assertTrue(listener.proposal.script().contains("select * from t"), listener.proposal.script());
        Assertions.assertTrue(listener.statuses.contains("continuing:1"), listener.statuses.toString());
        Assertions.assertEquals(reply, listener.deltas.toString());
        // the continuation sees the cut reply and the request to continue it
        List<ChatMessage> continuation = model.requests.get(1);
        Assertions.assertEquals(reply.substring(0, cut),
                ((AiMessage) continuation.get(continuation.size() - 2)).text());
        Assertions.assertEquals(SeatunnelConfigAgent.CONTINUE_PROMPT,
                ((UserMessage) continuation.get(continuation.size() - 1)).singleText());
    }

    @Test
    public void testAtMostThreeContinuations() {
        Model model = new Model();
        for (int i = 0; i <= SeatunnelConfigAgent.MAX_CONTINUATIONS; i++) {
            model.reply("part " + i + " ", FinishReason.LENGTH);
        }
        RecordingListener listener = chat(agent(model, Duration.ofSeconds(10)));
        Assertions.assertNull(listener.error);
        Assertions.assertEquals(1 + SeatunnelConfigAgent.MAX_CONTINUATIONS, model.requests.size());
        Assertions.assertTrue(listener.statuses.contains("continuing:" + SeatunnelConfigAgent.MAX_CONTINUATIONS));
        Assertions.assertEquals("part 0 part 1 part 2 part 3 ", listener.done);
    }

    @Test
    public void testASlowReplyThatKeepsComingIsNotCut() {
        Model model = new Model();
        model.calls.add(handler -> new Thread(() -> {
            StringBuilder text = new StringBuilder();
            for (int i = 0; i < 8; i++) {
                sleep(100);
                text.append("word ");
                handler.onPartialResponse("word ");
            }
            handler.onCompleteResponse(ChatResponse.builder().aiMessage(AiMessage.from(text.toString()))
                    .finishReason(FinishReason.STOP).build());
        }).start());
        // 800ms in total, never more than 100ms without output
        RecordingListener listener = chat(agent(model, Duration.ofMillis(400)));
        Assertions.assertNull(listener.error);
        Assertions.assertEquals("word word word word word word word word ", listener.done);
    }

    @Test
    public void testAModelThatSendsNothingTimesOut() {
        Model model = new Model();
        model.calls.add(handler -> handler.onPartialResponse("Here is"));
        RecordingListener listener = chat(agent(model, Duration.ofMillis(300)));
        Assertions.assertNotNull(listener.error);
        Assertions.assertTrue(listener.error.contains("sent nothing"), listener.error);
        // the output already started: not retried
        Assertions.assertEquals(1, model.requests.size());
    }

    @Test
    public void testRetryAFailureBeforeAnyOutput() {
        Model model = new Model();
        model.calls.add(handler -> handler.onError(new ThrottlingException("Too many requests")));
        model.reply("Hello", FinishReason.STOP);
        RecordingListener listener = chat(agent(model, Duration.ofSeconds(10)));
        Assertions.assertNull(listener.error);
        Assertions.assertEquals("Hello", listener.done);
        Assertions.assertTrue(listener.statuses.contains("retrying:Too many requests"), listener.statuses.toString());
        Assertions.assertEquals(2, model.requests.size());
    }

    @Test
    public void testNoRetryAfterOutputOrForABadRequest() {
        Model model = new Model();
        model.calls.add(handler -> {
            handler.onPartialResponse("Here is");
            handler.onError(new ThrottlingException("Too many requests"));
        });
        RecordingListener listener = chat(agent(model, Duration.ofSeconds(10)));
        Assertions.assertEquals("Too many requests", listener.error);
        Assertions.assertEquals(1, model.requests.size());

        Model badRequest = new Model();
        badRequest.calls.add(handler -> handler.onError(new IllegalArgumentException("invalid model id")));
        RecordingListener refused = chat(agent(badRequest, Duration.ofSeconds(10)));
        Assertions.assertEquals("invalid model id", refused.error);
        Assertions.assertEquals(1, badRequest.requests.size());
    }

    @Test
    public void testRetryable() {
        Assertions.assertTrue(SeatunnelConfigAgent.retryable(new IOException("Connection reset")));
        Assertions.assertTrue(SeatunnelConfigAgent.retryable(new RuntimeException(new ThrottlingException("x"))));
        Assertions.assertTrue(SeatunnelConfigAgent.retryable(SdkServiceException.builder().statusCode(503).build()));
        Assertions.assertTrue(SeatunnelConfigAgent.retryable(SdkServiceException.builder().statusCode(429).build()));
        Assertions.assertFalse(SeatunnelConfigAgent.retryable(SdkServiceException.builder().statusCode(400).build()));
        Assertions.assertFalse(SeatunnelConfigAgent.retryable(new IllegalArgumentException("bad")));
    }

    private static void sleep(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
