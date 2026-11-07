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

package org.apache.dolphinscheduler.plugin.task.seatunnel.self;

import org.apache.commons.io.IOUtils;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

public class SeatunnelRestClientTest {

    private static final String JOB_INFO = "{\"jobId\":\"1166206593352597505\",\"jobName\":\"orders\","
            + "\"jobStatus\":\"RUNNING\",\"createTime\":\"2026-10-24 10:48:39\",\"startTime\":\"2026-10-24 10:48:39\","
            + "\"metrics\":{\"SinkCommittedCount\":\"10\",\"SourceReceivedCount\":\"12\",\"SinkWriteCount\":\"11\","
            + "\"TableSinkWriteCount\":{\"Sink[0].default.default.default\":\"11\"}}}";

    private HttpServer server;

    private final AtomicReference<String> authorization = new AtomicReference<>();

    private final AtomicReference<String> stopBody = new AtomicReference<>();

    @BeforeEach
    public void setUp() throws IOException {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/job-info/", exchange -> {
            authorization.set(exchange.getRequestHeaders().getFirst("Authorization"));
            String id = exchange.getRequestURI().getPath().substring("/job-info/".length());
            respond(exchange, 200, "1166206593352597505".equals(id) ? JOB_INFO : "{\"jobId\":\"" + id + "\"}");
        });
        server.createContext("/running-jobs", exchange -> respond(exchange, 200,
                "[{\"jobId\":\"1166206593352597505\",\"jobName\":\"orders\",\"jobStatus\":\"RUNNING\"}]"));
        server.createContext("/stop-job", exchange -> {
            stopBody.set(IOUtils.toString(exchange.getRequestBody(), StandardCharsets.UTF_8));
            respond(exchange, 200, "{\"jobId\":\"1166206593352597505\"}");
        });
        server.start();
    }

    @AfterEach
    public void after() {
        server.stop(0);
    }

    private static void respond(HttpExchange exchange, int code, String body) throws IOException {
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        exchange.sendResponseHeaders(code, bytes.length);
        try (OutputStream out = exchange.getResponseBody()) {
            out.write(bytes);
        }
    }

    private String url() {
        return "http://127.0.0.1:" + server.getAddress().getPort();
    }

    @Test
    public void testJobInfo() throws Exception {
        SeatunnelRestClient client = new SeatunnelRestClient(Collections.singletonList(url()), null, 60);
        SeatunnelRestClient.JobInfo info = client.jobInfo(1166206593352597505L);
        Assertions.assertEquals("RUNNING", info.getStatus());
        Assertions.assertEquals(12, info.getReadCount());
        Assertions.assertEquals(11, info.getWriteCount());
        Assertions.assertEquals(10, info.getCommittedCount());
        Assertions.assertEquals("2026-10-24 10:48:39", info.getStartTime());
        Assertions.assertNull(info.getFinishTime());

        Assertions.assertEquals(SeatunnelJobClient.NOT_FOUND, client.jobInfo(123).getStatus());
        Assertions.assertFalse(client.jobInfo(123).hasCounts());
    }

    @Test
    public void testRunningJobsAndStop() throws Exception {
        SeatunnelRestClient client = new SeatunnelRestClient(Collections.singletonList(url()), null, 60);
        List<SeatunnelJobClient.Job> jobs = client.runningJobs();
        Assertions.assertEquals(1, jobs.size());
        Assertions.assertEquals(1166206593352597505L, jobs.get(0).getId());
        Assertions.assertEquals("orders", jobs.get(0).getName());

        client.stopJob(1166206593352597505L);
        Assertions.assertEquals("{\"jobId\":1166206593352597505,\"isStopWithSavePoint\":false}", stopBody.get());
    }

    @Test
    public void testStopWithSavepoint() throws Exception {
        String unreachable = "http://127.0.0.1:" + freePort();
        SeatunnelRestClient client = new SeatunnelRestClient(Arrays.asList(unreachable, url()), null, 60);
        Assertions.assertTrue(client.stopJobWithSavepoint(1166206593352597505L, 5000));
        Assertions.assertEquals("{\"jobId\":1166206593352597505,\"isStopWithSavePoint\":true}", stopBody.get());

        // the savepoint takes longer than the wait: the request is not sent to the next node
        AtomicInteger slowRequests = new AtomicInteger();
        server.createContext("/slow/stop-job", exchange -> {
            slowRequests.incrementAndGet();
            try {
                Thread.sleep(1000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            respond(exchange, 200, "{}");
        });
        client = new SeatunnelRestClient(Arrays.asList(url() + "/slow", url() + "/slow"), null, 60);
        Assertions.assertFalse(client.stopJobWithSavepoint(1166206593352597505L, 200));
        Assertions.assertEquals(1, slowRequests.get());

        server.createContext("/refused/stop-job", exchange -> respond(exchange, 400, "{\"err\":\"not running\"}"));
        SeatunnelRestClient refused = new SeatunnelRestClient(Collections.singletonList(url() + "/refused"), null,
                60);
        IOException e = Assertions.assertThrows(IOException.class,
                () -> refused.stopJobWithSavepoint(1166206593352597505L, 5000));
        Assertions.assertTrue(e.getMessage().contains("HTTP 400"), e.getMessage());
    }

    @Test
    public void testSkipTheNodesThatAreDown() throws Exception {
        String down = "http://127.0.0.1:" + freePort();
        SeatunnelRestClient client = new SeatunnelRestClient(Arrays.asList(down, url()), null, 60);
        Assertions.assertEquals("RUNNING", client.jobInfo(1166206593352597505L).getStatus());

        SeatunnelRestClient allDown = new SeatunnelRestClient(Collections.singletonList(down), null, 60);
        IOException e = Assertions.assertThrows(IOException.class, () -> allDown.jobInfo(1L));
        Assertions.assertTrue(e.getMessage().startsWith(down), e.getMessage());

        IOException none = Assertions.assertThrows(IOException.class,
                () -> new SeatunnelRestClient(Collections.emptyList(), null, 60).jobInfo(1L));
        Assertions.assertTrue(none.getMessage().contains("no REST address"), none.getMessage());
    }

    @Test
    public void testAddressesFromTheConfigOfSeatunnel(@TempDir Path home) throws Exception {
        Path config = Files.createDirectories(home.resolve("config"));
        Files.write(config.resolve("hazelcast-client.yaml"), ("hazelcast-client:\n"
                + "  cluster-name: seatunnel\n"
                + "  network:\n"
                + "    cluster-members:\n"
                + "      - node01:5801\n"
                + "      - node02:5801\n"
                + "      - node02:5802\n"
                + "      - node03:5802\n").getBytes(StandardCharsets.UTF_8));
        Files.write(config.resolve("seatunnel.yaml"), ("seatunnel:\n"
                + "  engine:\n"
                + "    print-job-metrics-info-interval: 30\n"
                + "    http:\n"
                + "      enable-http: true\n"
                + "      port: 8090\n"
                + "      enable-basic-auth: true\n"
                + "      basic-auth-username: admin\n"
                + "      basic-auth-password: secret\n").getBytes(StandardCharsets.UTF_8));

        SeatunnelRestClient client = SeatunnelRestClient.of(home.toString(), null);
        Assertions.assertEquals(Arrays.asList("http://node01:8090", "http://node02:8090", "http://node03:8090"),
                client.getBaseUrls());
        Assertions.assertEquals(30, client.getMetricsIntervalSeconds());

        // SEATUNNEL_REST_URLS wins, the basic auth of the config is sent
        SeatunnelRestClient overridden = SeatunnelRestClient.of(home.toString(), " " + url() + "/ ,");
        Assertions.assertEquals(Collections.singletonList(url()), overridden.getBaseUrls());
        overridden.jobInfo(1166206593352597505L);
        Assertions.assertEquals("Basic YWRtaW46c2VjcmV0", authorization.get());

        Files.write(config.resolve("seatunnel.yaml"),
                "seatunnel:\n  engine:\n    http:\n      enable-http: false\n".getBytes(StandardCharsets.UTF_8));
        Assertions.assertFalse(SeatunnelRestClient.of(home.toString(), null).isAvailable());

        Files.delete(config.resolve("seatunnel.yaml"));
        Assertions.assertEquals(Arrays.asList("http://node01:8080", "http://node02:8080", "http://node03:8080"),
                SeatunnelRestClient.of(home.toString(), null).getBaseUrls());
        Assertions.assertFalse(SeatunnelRestClient.of(null, null).isAvailable());
    }

    @Test
    public void testBaseUrls() {
        Assertions.assertEquals(Arrays.asList("http://10.0.0.1:8080", "http://[::1]:8080", "http://node01:8080"),
                SeatunnelRestClient.baseUrls(Arrays.asList("10.0.0.1:5801", "[::1]:5801", "node01"), 8080));
    }

    private static int freePort() throws IOException {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }
}
