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
import org.apache.dolphinscheduler.common.utils.JSONUtils;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.LongSupplier;

import lombok.extern.slf4j.Slf4j;

import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import com.google.common.util.concurrent.ThreadFactoryBuilder;

/**
 * The chat requests of the assistant, independent of the connections of the browser: the events of a request are
 * kept, a browser that lost its connection gets the ones it missed when it reconnects, the request goes on in the
 * meantime. A request is cancelled when the user stops it, or when no browser is connected for a while.
 */
@Slf4j
public class SeatunnelChatTurns implements AutoCloseable {

    /**
     * The most requests kept, the oldest finished ones are dropped first
     */
    static final int MAX_TURNS = 200;

    private final AiProperties.Chat config;

    private final LongSupplier clock;

    private final Map<String, ChatTurn> turns = new ConcurrentHashMap<>();

    private final ScheduledExecutorService scheduler;

    public SeatunnelChatTurns(AiProperties.Chat config) {
        this(config, System::currentTimeMillis, true);
    }

    /**
     * @param schedule whether the heartbeats and the sweeps run by themselves, false in the tests
     */
    SeatunnelChatTurns(AiProperties.Chat config, LongSupplier clock, boolean schedule) {
        this.config = config;
        this.clock = clock;
        if (schedule) {
            this.scheduler = Executors.newSingleThreadScheduledExecutor(
                    new ThreadFactoryBuilder().setNameFormat("ai-assistant-turns").setDaemon(true).build());
            long heartbeat = Math.max(1000, config.getHeartbeat().toMillis());
            scheduler.scheduleAtFixedRate(this::heartbeat, heartbeat, heartbeat, TimeUnit.MILLISECONDS);
            scheduler.scheduleAtFixedRate(this::sweep, 10, 10, TimeUnit.SECONDS);
        } else {
            this.scheduler = null;
        }
    }

    public ChatTurn create(int userId) {
        if (turns.size() >= MAX_TURNS) {
            evict();
        }
        ChatTurn turn = new ChatTurn(UUID.randomUUID().toString(), userId, clock.getAsLong());
        turns.put(turn.id, turn);
        return turn;
    }

    public Optional<ChatTurn> get(String turnId) {
        return turnId == null ? Optional.empty() : Optional.ofNullable(turns.get(turnId));
    }

    public void remove(ChatTurn turn) {
        turns.remove(turn.id);
    }

    /**
     * @param after the last event the browser got, 0 for all of them
     */
    public SseEmitter subscribe(ChatTurn turn, long after) {
        return subscribe(turn, after, new SseEmitter(config.getRequestTimeout().toMillis()));
    }

    SseEmitter subscribe(ChatTurn turn, long after, SseEmitter emitter) {
        emitter.onCompletion(() -> turn.unsubscribe(emitter));
        emitter.onTimeout(() -> turn.unsubscribe(emitter));
        emitter.onError(error -> turn.unsubscribe(emitter));
        turn.subscribe(emitter, after);
        return emitter;
    }

    /**
     * Keeps the connections of the browsers alive behind the proxies: a comment, ignored by the browsers
     */
    void heartbeat() {
        try {
            turns.values().forEach(ChatTurn::ping);
        } catch (Exception e) {
            log.warn("The heartbeat of the assistant requests failed", e);
        }
    }

    /**
     * Cancels the requests that lasted too long or have no browser for a while, drops the finished ones kept long
     * enough
     */
    void sweep() {
        long now = clock.getAsLong();
        for (Iterator<ChatTurn> it = turns.values().iterator(); it.hasNext();) {
            ChatTurn turn = it.next();
            synchronized (turn) {
                if (turn.finished) {
                    if (now - turn.finishedAt > config.getKeepFinished().toMillis()) {
                        it.remove();
                    }
                } else if (now - turn.createdAt > config.getRequestTimeout().toMillis()) {
                    log.warn("The assistant request {} lasted more than {}, cancel it", turn.id,
                            config.getRequestTimeout());
                    turn.publish("error", Map.of("message", "the request took more than "
                            + config.getRequestTimeout().toMinutes() + " minutes"));
                    turn.cancel();
                } else if (turn.subscribers.isEmpty()
                        && now - turn.lastSubscribed > config.getOrphanTimeout().toMillis()) {
                    log.info("No browser for the assistant request {} since {}ms, cancel it", turn.id,
                            now - turn.lastSubscribed);
                    turn.cancel();
                }
            }
        }
    }

    private void evict() {
        turns.values().stream().filter(turn -> turn.finished)
                .min((a, b) -> Long.compare(a.finishedAt, b.finishedAt))
                .ifPresent(this::remove);
    }

    int size() {
        return turns.size();
    }

    @Override
    public void close() {
        if (scheduler != null) {
            scheduler.shutdownNow();
        }
    }

    /**
     * A chat request: its events, numbered from 1, and the connected browsers
     */
    public final class ChatTurn {

        private final String id;
        private final int userId;
        private final long createdAt;
        private final AtomicBoolean cancelled = new AtomicBoolean(false);
        private final List<Event> events = new ArrayList<>();
        private final List<SseEmitter> subscribers = new ArrayList<>();
        private boolean finished;
        private long finishedAt;
        private long lastSubscribed;

        private ChatTurn(String id, int userId, long createdAt) {
            this.id = id;
            this.userId = userId;
            this.createdAt = createdAt;
            this.lastSubscribed = createdAt;
        }

        public String id() {
            return id;
        }

        public int userId() {
            return userId;
        }

        public boolean isCancelled() {
            return cancelled.get();
        }

        public void cancel() {
            cancelled.set(true);
        }

        public synchronized boolean isFinished() {
            return finished;
        }

        /**
         * Sends the event to the connected browsers and keeps it for the ones that reconnect
         */
        public synchronized void publish(String name, Object data) {
            if (finished) {
                return;
            }
            Event event = new Event(events.size() + 1, name, JSONUtils.toJsonString(data));
            events.add(event);
            for (Iterator<SseEmitter> it = subscribers.iterator(); it.hasNext();) {
                if (!send(it.next(), event)) {
                    it.remove();
                }
            }
            noteSubscribers();
        }

        /**
         * The request ended, the connected browsers are completed
         */
        public synchronized void finish() {
            if (finished) {
                return;
            }
            finished = true;
            finishedAt = clock.getAsLong();
            for (SseEmitter emitter : subscribers) {
                complete(emitter);
            }
            subscribers.clear();
        }

        private synchronized void subscribe(SseEmitter emitter, long after) {
            for (Event event : events) {
                if (event.seq > after && !send(emitter, event)) {
                    return;
                }
            }
            if (finished) {
                complete(emitter);
                return;
            }
            subscribers.add(emitter);
            lastSubscribed = clock.getAsLong();
        }

        private synchronized void unsubscribe(SseEmitter emitter) {
            if (subscribers.remove(emitter)) {
                noteSubscribers();
            }
        }

        private synchronized void ping() {
            if (finished) {
                return;
            }
            for (Iterator<SseEmitter> it = subscribers.iterator(); it.hasNext();) {
                try {
                    it.next().send(SseEmitter.event().comment("ping"));
                } catch (IOException | IllegalStateException e) {
                    it.remove();
                }
            }
            noteSubscribers();
        }

        private void noteSubscribers() {
            if (!subscribers.isEmpty()) {
                lastSubscribed = clock.getAsLong();
            }
        }

        synchronized int subscribers() {
            return subscribers.size();
        }

        synchronized int events() {
            return events.size();
        }
    }

    private static boolean send(SseEmitter emitter, Event event) {
        try {
            emitter.send(SseEmitter.event().id(String.valueOf(event.seq)).name(event.name).data(event.json));
            return true;
        } catch (IOException | IllegalStateException e) {
            // the browser closed the connection, the request goes on
            return false;
        }
    }

    private static void complete(SseEmitter emitter) {
        try {
            emitter.complete();
        } catch (IllegalStateException e) {
            // already completed
        }
    }

    private static final class Event {

        private final long seq;
        private final String name;
        private final String json;

        private Event(long seq, String name, String json) {
            this.seq = seq;
            this.name = name;
            this.json = json;
        }
    }
}
