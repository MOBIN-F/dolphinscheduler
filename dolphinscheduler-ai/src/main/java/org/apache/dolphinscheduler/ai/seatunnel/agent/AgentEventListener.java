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

/**
 * Events of a chat request, sent to the browser as server-sent events.
 */
public interface AgentEventListener {

    String STATUS_THINKING = "thinking";
    String STATUS_TOOL = "tool";
    String STATUS_VALIDATING_LOCAL = "validating_local";
    String STATUS_VALIDATING_ENGINE = "validating_engine";
    String STATUS_FIXING = "fixing";
    String STATUS_TUNING = "tuning";
    String STATUS_HTTP_SAMPLE = "http_sample";
    String STATUS_LIST_CONNECTIONS = "list_connections";
    String STATUS_BROWSE = "browse";
    String STATUS_DESCRIBE = "describe";
    /** The request waits for a free worker */
    String STATUS_QUEUED = "queued";
    /** The model call failed before any output, it is retried, the detail tells why */
    String STATUS_RETRYING = "retrying";
    /** The reply was cut by the token limit, the model continues it, the detail is the count of continuations */
    String STATUS_CONTINUING = "continuing";

    /**
     * A chunk of the assistant reply.
     */
    void onDelta(String text);

    /**
     * Progress of the request, e.g. a tool call or the validation.
     */
    void onStatus(String status, String detail);

    void onProposal(SeatunnelProposal proposal);

    /**
     * The raw response of an HTTP API call, shown to the user only.
     */
    default void onHttpResponse(HttpResponseSample sample) {
    }

    /**
     * A step of the progress started, e.g. a tool call.
     */
    default void onStepStart(AgentStep step) {
    }

    /**
     * A step of the progress finished, with its result.
     */
    default void onStepEnd(AgentStep step) {
    }

    /**
     * Sampled data of a source, shown to the user only.
     */
    default void onSample(DataSample sample) {
    }

    /**
     * The request is finished.
     *
     * @param assistantMessage the reply without the config, the browser keeps it in the history
     */
    void onDone(String assistantMessage);

    void onError(String message);
}
