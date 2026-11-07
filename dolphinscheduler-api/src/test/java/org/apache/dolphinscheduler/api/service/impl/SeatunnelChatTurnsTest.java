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

import org.apache.dolphinscheduler.ai.config.AiProperties;
import org.apache.dolphinscheduler.ai.seatunnel.agent.SeatunnelProposal;
import org.apache.dolphinscheduler.ai.seatunnel.validation.ValidationIssue;
import org.apache.dolphinscheduler.ai.seatunnel.validation.ValidationResult;

import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

public class SeatunnelChatTurnsTest {

    /**
     * Records what is sent, its connection drops when asked
     */
    static class Browser extends SseEmitter {

        final List<String> events = new ArrayList<>();
        boolean dropped;
        boolean completed;

        @Override
        public void send(SseEventBuilder builder) throws IOException {
            if (dropped) {
                throw new IOException("Broken pipe");
            }
            events.add(builder.build().stream().map(data -> String.valueOf(data.getData()))
                    .collect(Collectors.joining()));
        }

        @Override
        public synchronized void complete() {
            completed = true;
        }

        List<String> names() {
            return events.stream().filter(event -> event.contains("event:"))
                    .map(event -> event.replaceAll("(?s).*event:([a-z_]+)\\n.*", "$1"))
                    .collect(Collectors.toList());
        }
    }

    private final AtomicLong now = new AtomicLong(1_000_000L);

    private AiProperties.Chat config;

    private SeatunnelChatTurns turns;

    @BeforeEach
    public void setUp() {
        config = new AiProperties.Chat();
        turns = new SeatunnelChatTurns(config, now::get, false);
    }

    @Test
    public void testTheEventsOfTheListener() {
        SeatunnelChatTurns.ChatTurn turn = turns.create(1);
        Browser browser = new Browser();
        turns.subscribe(turn, 0, browser);
        AiAssistantServiceImpl.SseEventListener listener = new AiAssistantServiceImpl.SseEventListener(turn);
        listener.onStatus("tool", "get_connector_info");
        listener.onDelta("hello");
        listener.onProposal(new SeatunnelProposal("env {}", "explain",
                ValidationResult.of(ValidationResult.STAGE_LOCAL,
                        List.of(ValidationIssue.warning("env", "job.mode is not set"))),
                ValidationResult.skipped(ValidationResult.STAGE_ENGINE, "not configured"), 0));
        listener.onDone("explain");
        Assertions.assertEquals(List.of("status", "delta", "proposal", "done"), browser.names());
        Assertions.assertTrue(browser.events.get(0).startsWith("id:1\n"), browser.events.get(0));
        Assertions.assertTrue(browser.events.get(3).startsWith("id:4\n"), browser.events.get(3));
        String proposal = browser.events.get(2);
        Assertions.assertTrue(proposal.contains("\"valid\":true"), proposal);
        Assertions.assertTrue(proposal.contains("job.mode is not set"), proposal);
        Assertions.assertTrue(browser.events.get(1).contains("{\"text\":\"hello\"}"), browser.events.get(1));
    }

    @Test
    public void testResumeAfterTheConnectionDropped() {
        SeatunnelChatTurns.ChatTurn turn = turns.create(1);
        Browser first = new Browser();
        turns.subscribe(turn, 0, first);
        turn.publish("turn", "{}");
        turn.publish("delta", "a");
        first.dropped = true;
        // the request goes on without a browser
        turn.publish("delta", "b");
        turn.publish("delta", "c");
        Assertions.assertFalse(turn.isCancelled());
        Assertions.assertEquals(0, turn.subscribers());

        Browser second = new Browser();
        turns.subscribe(turn, 2, second);
        Assertions.assertEquals(2, second.events.size());
        Assertions.assertTrue(second.events.get(0).startsWith("id:3\n"), second.events.get(0));
        turn.publish("done", "{}");
        turn.finish();
        Assertions.assertEquals(3, second.events.size());
        Assertions.assertTrue(second.completed);

        // a finished request is replayed and completed
        Browser late = new Browser();
        turns.subscribe(turn, 0, late);
        Assertions.assertEquals(5, late.events.size());
        Assertions.assertTrue(late.completed);
        // nothing is kept after the end
        turn.publish("delta", "x");
        Assertions.assertEquals(5, turn.events());
    }

    @Test
    public void testHeartbeatsOnlyToTheConnectedBrowsers() {
        SeatunnelChatTurns.ChatTurn turn = turns.create(1);
        Browser connected = new Browser();
        Browser gone = new Browser();
        turns.subscribe(turn, 0, connected);
        turns.subscribe(turn, 0, gone);
        gone.dropped = true;
        turns.heartbeat();
        Assertions.assertEquals(1, connected.events.size());
        Assertions.assertTrue(connected.events.get(0).startsWith(":ping"), connected.events.get(0));
        Assertions.assertEquals(1, turn.subscribers());
        // no event is kept for a heartbeat
        Assertions.assertEquals(0, turn.events());
    }

    @Test
    public void testCancelARequestWithoutBrowser() {
        config.setOrphanTimeout(Duration.ofMinutes(2));
        SeatunnelChatTurns.ChatTurn turn = turns.create(1);
        Browser browser = new Browser();
        turns.subscribe(turn, 0, browser);
        browser.dropped = true;
        turn.publish("delta", "a");
        now.addAndGet(Duration.ofMinutes(1).toMillis());
        turns.sweep();
        Assertions.assertFalse(turn.isCancelled());
        now.addAndGet(Duration.ofMinutes(2).toMillis());
        turns.sweep();
        Assertions.assertTrue(turn.isCancelled());
    }

    @Test
    public void testATooLongRequestAndTheExpiryOfTheFinishedOnes() {
        config.setRequestTimeout(Duration.ofMinutes(30));
        config.setKeepFinished(Duration.ofMinutes(10));
        SeatunnelChatTurns.ChatTurn running = turns.create(1);
        Browser browser = new Browser();
        turns.subscribe(running, 0, browser);
        SeatunnelChatTurns.ChatTurn done = turns.create(1);
        done.finish();

        now.addAndGet(Duration.ofMinutes(11).toMillis());
        turns.sweep();
        Assertions.assertFalse(turns.get(done.id()).isPresent());
        Assertions.assertTrue(turns.get(running.id()).isPresent());

        now.addAndGet(Duration.ofMinutes(20).toMillis());
        turns.sweep();
        Assertions.assertTrue(running.isCancelled());
        Assertions.assertTrue(browser.names().contains("error"), browser.events.toString());
    }

    @Test
    public void testAtMostSomeTurns() {
        for (int i = 0; i < SeatunnelChatTurns.MAX_TURNS + 5; i++) {
            turns.create(1).finish();
        }
        Assertions.assertTrue(turns.size() <= SeatunnelChatTurns.MAX_TURNS, String.valueOf(turns.size()));
    }
}
