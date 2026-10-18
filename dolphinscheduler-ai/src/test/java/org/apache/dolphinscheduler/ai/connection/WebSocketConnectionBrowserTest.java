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

import org.apache.dolphinscheduler.ai.security.HostGuard;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.BiConsumer;
import java.util.stream.Collectors;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

public class WebSocketConnectionBrowserTest {

    private final List<String> received = new CopyOnWriteArrayList<>();
    private final List<String> handshakeHeaders = new CopyOnWriteArrayList<>();
    private ServerSocket server;

    /**
     * A minimal WebSocket server: the handshake, the text frames sent by the client (masked) and by the server.
     *
     * @param status    the status of the handshake, 101 to accept it
     * @param onMessage receives each text message of the client and the stream to answer with
     */
    private String start(int status, BiConsumer<String, OutputStream> onMessage) throws IOException {
        server = new ServerSocket(0, 10, InetAddress.getLoopbackAddress());
        Thread thread = new Thread(() -> {
            try (Socket socket = server.accept()) {
                InputStream in = socket.getInputStream();
                OutputStream out = socket.getOutputStream();
                String key = null;
                for (String line : readHeaders(in)) {
                    handshakeHeaders.add(line);
                    if (line.toLowerCase().startsWith("sec-websocket-key:")) {
                        key = line.substring(line.indexOf(':') + 1).trim();
                    }
                }
                if (status != 101) {
                    out.write(("HTTP/1.1 " + status + " Refused\r\nContent-Length: 0\r\n\r\n")
                            .getBytes(StandardCharsets.US_ASCII));
                    out.flush();
                    return;
                }
                String accept = Base64.getEncoder().encodeToString(MessageDigest.getInstance("SHA-1")
                        .digest((key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11").getBytes(StandardCharsets.US_ASCII)));
                out.write(("HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n"
                        + "Sec-WebSocket-Accept: " + accept + "\r\n\r\n").getBytes(StandardCharsets.US_ASCII));
                out.flush();
                while (true) {
                    int first = in.read();
                    if (first < 0) {
                        return;
                    }
                    int opcode = first & 0x0F;
                    int second = in.read();
                    long length = second & 0x7F;
                    if (length == 126) {
                        length = (in.read() << 8) | in.read();
                    } else if (length == 127) {
                        length = 0;
                        for (int i = 0; i < 8; i++) {
                            length = (length << 8) | in.read();
                        }
                    }
                    byte[] mask = in.readNBytes(4);
                    byte[] payload = in.readNBytes((int) length);
                    for (int i = 0; i < payload.length; i++) {
                        payload[i] ^= mask[i % 4];
                    }
                    if (opcode == 8) {
                        return;
                    }
                    if (opcode == 1) {
                        String message = new String(payload, StandardCharsets.UTF_8);
                        received.add(message);
                        onMessage.accept(message, out);
                    }
                }
            } catch (Exception e) {
                // The client closed the connection
            }
        });
        thread.setDaemon(true);
        thread.start();
        return "ws://127.0.0.1:" + server.getLocalPort() + "/ws";
    }

    @AfterEach
    public void stop() throws IOException {
        if (server != null) {
            server.close();
        }
    }

    private static List<String> readHeaders(InputStream in) throws IOException {
        List<String> lines = new ArrayList<>();
        ByteArrayOutputStream line = new ByteArrayOutputStream();
        int previous = -1;
        int current;
        while ((current = in.read()) >= 0) {
            if (previous == '\r' && current == '\n') {
                String text = line.toString(StandardCharsets.US_ASCII).trim();
                if (text.isEmpty()) {
                    break;
                }
                lines.add(text);
                line.reset();
            } else if (current != '\r') {
                line.write(current);
            }
            previous = current;
        }
        return lines;
    }

    private static void send(OutputStream out, String text) {
        try {
            byte[] payload = text.getBytes(StandardCharsets.UTF_8);
            ByteArrayOutputStream frame = new ByteArrayOutputStream();
            frame.write(0x81);
            if (payload.length < 126) {
                frame.write(payload.length);
            } else {
                frame.write(126);
                frame.write(payload.length >> 8);
                frame.write(payload.length & 0xFF);
            }
            frame.write(payload);
            out.write(frame.toByteArray());
            out.flush();
        } catch (IOException e) {
            throw new IllegalStateException(e);
        }
    }

    private static SeatunnelConnection connection(String url, Map<String, String> params,
                                                  Map<String, String> secrets) {
        Map<String, String> all = new HashMap<>(params);
        all.put("url", url);
        return new SeatunnelConnection("ws_test", "WS", ConnectionType.WEBSOCKET, all, secrets);
    }

    private static WebSocketConnectionBrowser browser(Duration timeout) {
        return new WebSocketConnectionBrowser(timeout, new HostGuard(Collections.emptyList(), true));
    }

    @Test
    public void testAcknowledgementThenTrades() throws Exception {
        String url = start(101, (message, out) -> {
            if (message.contains("SUBSCRIBE")) {
                send(out, "{\"result\":null,\"id\":1}");
                for (int i = 0; i < 30; i++) {
                    send(out, "{\"e\":\"trade\",\"E\":" + (1700000000000L + i) + ",\"s\":\"BTCUSDT\",\"t\":" + i
                            + ",\"p\":\"65000.1" + i + "\",\"q\":\"0.001\",\"m\":true}");
                }
            }
        });
        SeatunnelConnection connection = connection(url, Map.of("auth_type", "NONE", "subscriptions",
                "{\"method\":\"SUBSCRIBE\",\"params\":[\"btcusdt@trade\"],\"id\":1}\n\n"), Map.of());
        WebSocketConnectionBrowser browser = browser(Duration.ofSeconds(5));
        Assertions.assertEquals(1, browser.list(connection, "").size());
        String subscription = browser.list(connection, "").get(0).path();

        ObjectDescription description = browser.describe(connection, subscription);
        Assertions.assertEquals("json", description.format());
        Assertions.assertEquals(List.of("e", "E", "s", "t", "p", "q", "m"),
                description.fields().stream().map(DescribedField::name).collect(Collectors.toList()));
        Assertions.assertEquals(WebSocketConnectionBrowser.MAX_MESSAGES, description.samples().size());
        Assertions.assertTrue(description.note().contains("19 of the 20 messages"), description.note());
        Assertions.assertTrue(description.note().contains("{id,result}"), description.note());
        Assertions.assertTrue(description.note().contains("the fields e/E differ only by case"), description.note());
        Assertions.assertEquals(List.of(subscription), received);
    }

    @Test
    public void testAuthenticationMessageAndHeaders() throws Exception {
        String url = start(101, (message, out) -> {
            if (message.startsWith("{\"op\":\"auth\"")) {
                send(out, "{\"event\":\"login\",\"ok\":true}");
            } else {
                send(out, "price,1.5");
            }
        });
        SeatunnelConnection connection = connection(url, Map.of("auth_type", "MESSAGE",
                "headers", "X-Client: ds\nHost: evil"), Map.of("auth_message", "{\"op\":\"auth\",\"token\":\"s3\"}"));
        ObjectDescription description = browser(Duration.ofSeconds(2)).describe(connection, "sub-1");
        Assertions.assertEquals(List.of("{\"op\":\"auth\",\"token\":\"s3\"}", "sub-1"), received);
        Assertions.assertTrue(handshakeHeaders.contains("X-Client: ds"), handshakeHeaders::toString);
        // One JSON object and one text line
        Assertions.assertEquals("json", description.format());
        Assertions.assertTrue(description.note().contains("1 messages are not JSON"), description.note());

        received.clear();
        handshakeHeaders.clear();
        stop();
        String bearer = start(101, (message, out) -> {
        });
        SeatunnelConnection token = connection(bearer, Map.of("auth_type", "BEARER"), Map.of("token", "t0k"));
        browser(Duration.ofSeconds(1)).test(token);
        Assertions.assertTrue(handshakeHeaders.contains("Authorization: Bearer t0k"), handshakeHeaders::toString);
    }

    @Test
    public void testNoMessageAndRejectedHandshake() throws Exception {
        String url = start(101, (message, out) -> {
        });
        ObjectDescription silent = browser(Duration.ofSeconds(1)).describe(connection(url, Map.of(), Map.of()), "x");
        Assertions.assertEquals("unknown", silent.format());
        Assertions.assertTrue(silent.note().contains("no message received"), silent.note());

        stop();
        String refused = start(451, (message, out) -> {
        });
        IllegalStateException error = Assertions.assertThrows(IllegalStateException.class,
                () -> browser(Duration.ofSeconds(2)).describe(connection(refused, Map.of(), Map.of()), "x"));
        Assertions.assertTrue(error.getMessage().contains("HTTP 451") && error.getMessage().contains("region"),
                error.getMessage());
    }

    @Test
    public void testInvalidAndDeniedAddresses() {
        WebSocketConnectionBrowser guarded = new WebSocketConnectionBrowser(Duration.ofSeconds(1),
                new HostGuard(Collections.emptyList(), false));
        IllegalArgumentException scheme = Assertions.assertThrows(IllegalArgumentException.class,
                () -> guarded.test(connection("https://example.com/ws", Map.of(), Map.of())));
        Assertions.assertTrue(scheme.getMessage().contains("ws://"), scheme.getMessage());
        IllegalArgumentException denied = Assertions.assertThrows(IllegalArgumentException.class,
                () -> guarded.test(connection("ws://169.254.169.254/ws", Map.of(), Map.of())));
        Assertions.assertTrue(denied.getMessage().contains("not allowed"), denied.getMessage());
    }
}
