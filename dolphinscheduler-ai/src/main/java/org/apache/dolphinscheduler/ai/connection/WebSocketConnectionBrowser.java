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

package org.apache.dolphinscheduler.ai.connection;

import org.apache.dolphinscheduler.ai.seatunnel.agent.JsonFieldInferrer;
import org.apache.dolphinscheduler.ai.security.HostGuard;
import org.apache.dolphinscheduler.ai.security.SensitiveData;

import java.net.ConnectException;
import java.net.URI;
import java.net.UnknownHostException;
import java.net.http.HttpClient;
import java.net.http.HttpTimeoutException;
import java.net.http.WebSocket;
import java.net.http.WebSocketHandshakeException;
import java.nio.channels.UnresolvedAddressException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;

/**
 * Lists the subscriptions of a WebSocket connection and samples the messages pushed after a subscription to infer
 * the fields: connects, sends the authentication message and the subscription, then keeps the first messages received
 * within the timeout. The control messages, e.g. the acknowledgement of the subscription, are told apart from the
 * data messages by their fields.
 */
public class WebSocketConnectionBrowser implements ConnectionBrowser {

    static final int MAX_MESSAGES = 20;
    static final int MAX_MESSAGE_CHARS = 256 * 1024;
    private static final int MAX_SAMPLE_CHARS = 2000;
    private static final Duration TEST_WAIT = Duration.ofSeconds(2);
    /**
     * Set by the HTTP client or the WebSocket protocol, they can not be added to the handshake
     */
    private static final Set<String> RESTRICTED_HEADERS = Set.of("connection", "content-length", "expect", "host",
            "upgrade", "sec-websocket-accept", "sec-websocket-extensions", "sec-websocket-key",
            "sec-websocket-protocol", "sec-websocket-version");

    private final Duration timeout;
    private final HostGuard hostGuard;
    private final ObjectMapper mapper = new ObjectMapper();

    /**
     * @param timeout the timeout of the handshake, and how long the messages are waited for
     */
    public WebSocketConnectionBrowser(Duration timeout, HostGuard hostGuard) {
        this.timeout = timeout;
        this.hostGuard = hostGuard;
    }

    @Override
    public boolean supports(ConnectionType type) {
        return type == ConnectionType.WEBSOCKET;
    }

    @Override
    public void test(SeatunnelConnection connection) throws Exception {
        try (Session session = open(connection)) {
            session.sendAuthentication();
            // The server closes the connection quickly when the authentication is rejected
            session.collect(1, TEST_WAIT);
            if (session.closeCode != null) {
                throw new IllegalStateException("the server closed the connection with code " + session.closeCode
                        + (session.closeReason.isEmpty() ? "" : ": " + session.closeReason));
            }
        }
    }

    @Override
    public List<BrowseNode> list(SeatunnelConnection connection, String parent) {
        return subscriptions(connection).stream().map(message -> new BrowseNode(message, message, true))
                .collect(Collectors.toList());
    }

    @Override
    public ObjectDescription describe(SeatunnelConnection connection, String subscription) throws Exception {
        List<String> messages;
        String closed;
        try (Session session = open(connection)) {
            session.sendAuthentication();
            if (subscription != null && !subscription.isBlank()) {
                session.send(subscription.trim());
            }
            messages = session.collect(MAX_MESSAGES, timeout);
            closed = session.closeCode == null ? null
                    : "the server closed the connection with code " + session.closeCode
                            + (session.closeReason.isEmpty() ? "" : ": " + session.closeReason);
        }
        String object = subscription == null || subscription.isBlank() ? connection.param("url") : subscription;
        if (messages.isEmpty()) {
            return new ObjectDescription(object, "unknown", List.of(), null,
                    (closed != null ? closed : "no message received within " + timeout.toSeconds() + "s")
                            + ", check the subscription message, or ask the user for the message format and fields",
                    List.of());
        }
        // Shown to the user only, with the personal data masked
        List<String> samples = messages.stream().map(SensitiveData::maskSample)
                .map(message -> message.length() > MAX_SAMPLE_CHARS ? message.substring(0, MAX_SAMPLE_CHARS) + "..."
                        : message)
                .collect(Collectors.toList());
        Map<String, ArrayNode> groups = new LinkedHashMap<>();
        int notJson = 0;
        for (String message : messages) {
            JsonNode node = null;
            try {
                node = mapper.readTree(message);
            } catch (Exception e) {
                // Not JSON
            }
            if (node == null || !node.isObject()) {
                notJson++;
                continue;
            }
            Set<String> names = new TreeSet<>();
            node.fieldNames().forEachRemaining(names::add);
            groups.computeIfAbsent(String.join(",", names), key -> mapper.createArrayNode()).add(node);
        }
        if (groups.isEmpty()) {
            return new ObjectDescription(object, "text", List.of(), null,
                    "the " + messages.size() + " messages received are not JSON objects, use format = \"text\" "
                            + "with field_delimiter, or ask the user for the format",
                    samples);
        }
        // The data messages are the most frequent shape, the others are control messages
        Map.Entry<String, ArrayNode> data = groups.entrySet().stream()
                .max((a, b) -> Integer.compare(a.getValue().size(), b.getValue().size())).get();
        JsonFieldInferrer.RecordSchema schema = JsonFieldInferrer.records(data.getValue());
        StringBuilder note = new StringBuilder("inferred from " + data.getValue().size() + " of the "
                + messages.size() + " messages received");
        List<String> controls = groups.entrySet().stream().filter(entry -> entry != data)
                .map(entry -> entry.getValue().size() + " with the fields {" + entry.getKey() + "}")
                .collect(Collectors.toList());
        if (!controls.isEmpty()) {
            note.append("; other messages, e.g. acknowledgements of the subscription: ")
                    .append(String.join(", ", controls))
                    .append(": they become rows with empty fields, filter them out after the source (e.g. a Filter "
                            + "transform on a field of the data messages)");
        }
        if (notJson > 0) {
            note.append("; ").append(notJson).append(" messages are not JSON objects");
        }
        // e.g. e / E and t / T of the Binance trades
        Map<String, List<String>> byLowerCase = schema.fields().stream().map(DescribedField::name)
                .collect(Collectors.groupingBy(name -> name.toLowerCase(Locale.ROOT), LinkedHashMap::new,
                        Collectors.toList()));
        List<String> clashes = byLowerCase.values().stream().filter(names -> names.size() > 1)
                .map(names -> String.join("/", names)).collect(Collectors.toList());
        if (!clashes.isEmpty()) {
            note.append("; the fields ").append(String.join(", ", clashes)).append(" differ only by case: rename "
                    + "them (e.g. a Sql transform with aliases) before a sink with case-insensitive column names such "
                    + "as MySQL or ClickHouse");
        }
        return new ObjectDescription(object, "json", schema.fields(), null, note.toString(), samples);
    }

    static List<String> subscriptions(SeatunnelConnection connection) {
        return Stream.of(connection.param("subscriptions").split("\\r?\\n")).map(String::trim)
                .filter(line -> !line.isEmpty()).collect(Collectors.toList());
    }

    private Session open(SeatunnelConnection connection) throws Exception {
        URI uri;
        try {
            uri = URI.create(connection.param("url").trim());
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("Invalid WebSocket url " + connection.param("url"));
        }
        String scheme = uri.getScheme() == null ? "" : uri.getScheme().toLowerCase(Locale.ROOT);
        if (!(scheme.equals("ws") || scheme.equals("wss")) || uri.getHost() == null) {
            throw new IllegalArgumentException("The url must start with ws:// or wss://: " + connection.param("url"));
        }
        String denied = hostGuard.checkAddress(uri.getHost());
        if (denied != null) {
            throw new IllegalArgumentException(denied);
        }
        HttpClient client = HttpClient.newBuilder().connectTimeout(timeout).build();
        WebSocket.Builder builder = client.newWebSocketBuilder().connectTimeout(timeout);
        headers(connection).forEach((name, value) -> {
            if (!RESTRICTED_HEADERS.contains(name.toLowerCase(Locale.ROOT))) {
                builder.header(name, value);
            }
        });
        Session session = new Session(connection);
        try {
            session.socket = builder.buildAsync(uri, session).get(timeout.toMillis() + 1000, TimeUnit.MILLISECONDS);
        } catch (Exception e) {
            throw new IllegalStateException(explain(e, uri), e);
        }
        return session;
    }

    /**
     * The headers of the handshake: the plain headers and the authentication.
     */
    static Map<String, String> headers(SeatunnelConnection connection) {
        Map<String, String> headers = new LinkedHashMap<>();
        for (String header : connection.param("headers").split("\\r?\\n")) {
            int colon = header.indexOf(':');
            if (colon > 0) {
                headers.put(header.substring(0, colon).trim(), header.substring(colon + 1).trim());
            }
        }
        String auth = connection.param("auth_type");
        if (auth.equals("BEARER")) {
            headers.put("Authorization", "Bearer " + connection.secret("token"));
        } else if (auth.equals("HEADER") && !connection.param("header_name").isBlank()) {
            headers.put(connection.param("header_name").trim(), connection.secret("header_value"));
        }
        return headers;
    }

    /**
     * @return why the handshake failed, for the user
     */
    static String explain(Throwable error, URI uri) {
        Throwable cause = error instanceof ExecutionException && error.getCause() != null ? error.getCause() : error;
        if (cause instanceof WebSocketHandshakeException) {
            int status = ((WebSocketHandshakeException) cause).getResponse().statusCode();
            String hint = status == 401 || status == 403 ? ", check the authentication"
                    : status == 451 ? ", the server refuses the region of the api-server (e.g. Binance refuses the "
                            + "US addresses, use data-stream.binance.vision or stream.binance.us)"
                            : status == 404 ? ", check the path of the url" : "";
            return "the WebSocket handshake with " + uri.getHost() + " was rejected with HTTP " + status + hint;
        }
        if (cause instanceof TimeoutException || cause instanceof HttpTimeoutException) {
            return "no answer from " + uri.getHost() + " within the timeout, check that the api-server can reach it";
        }
        for (Throwable item = cause; item != null; item = item.getCause()) {
            if (item instanceof UnresolvedAddressException || item instanceof UnknownHostException) {
                return "unknown host " + uri.getHost() + " (the api-server can not resolve it)";
            }
            if (item instanceof ConnectException) {
                return "can not connect to " + uri.getHost() + ": " + item.getMessage();
            }
        }
        return cause.getMessage() == null ? cause.getClass().getSimpleName() : cause.getMessage();
    }

    /**
     * An open connection receiving the text messages.
     */
    private final class Session implements WebSocket.Listener, AutoCloseable {

        private static final String END = "\u0000end";
        private final SeatunnelConnection connection;
        private final LinkedBlockingQueue<String> messages = new LinkedBlockingQueue<>();
        private final StringBuilder partial = new StringBuilder();
        private WebSocket socket;
        private volatile Integer closeCode;
        private volatile String closeReason = "";

        private Session(SeatunnelConnection connection) {
            this.connection = connection;
        }

        @Override
        public CompletionStage<?> onText(WebSocket webSocket, CharSequence data, boolean last) {
            if (partial.length() < MAX_MESSAGE_CHARS) {
                partial.append(data, 0, Math.min(data.length(), MAX_MESSAGE_CHARS - partial.length()));
            }
            if (last) {
                messages.add(partial.toString());
                partial.setLength(0);
            }
            webSocket.request(1);
            return null;
        }

        @Override
        public CompletionStage<?> onClose(WebSocket webSocket, int statusCode, String reason) {
            closeCode = statusCode;
            closeReason = reason == null ? "" : reason;
            messages.add(END);
            return null;
        }

        @Override
        public void onError(WebSocket webSocket, Throwable error) {
            closeReason = String.valueOf(error.getMessage());
            closeCode = closeCode == null ? WebSocket.NORMAL_CLOSURE : closeCode;
            messages.add(END);
        }

        void sendAuthentication() throws Exception {
            if (connection.param("auth_type").equals("MESSAGE") && connection.hasSecret("auth_message")) {
                send(connection.secret("auth_message"));
            }
        }

        void send(String message) throws Exception {
            socket.sendText(message, true).get(timeout.toMillis(), TimeUnit.MILLISECONDS);
        }

        /**
         * @return the messages received until the count or the wait is reached, or the server closes
         */
        List<String> collect(int count, Duration wait) throws InterruptedException {
            List<String> received = new ArrayList<>();
            long deadline = System.nanoTime() + wait.toNanos();
            while (received.size() < count) {
                long left = deadline - System.nanoTime();
                if (left <= 0) {
                    break;
                }
                String message = messages.poll(left, TimeUnit.NANOSECONDS);
                if (message == null || END.equals(message)) {
                    break;
                }
                received.add(message);
            }
            return received;
        }

        @Override
        public void close() {
            if (socket != null && !socket.isOutputClosed()) {
                CompletableFuture<WebSocket> closing = socket.sendClose(WebSocket.NORMAL_CLOSURE, "done");
                try {
                    closing.get(1, TimeUnit.SECONDS);
                } catch (Exception e) {
                    // The connection is aborted below
                }
            }
            if (socket != null) {
                socket.abort();
            }
        }
    }
}
