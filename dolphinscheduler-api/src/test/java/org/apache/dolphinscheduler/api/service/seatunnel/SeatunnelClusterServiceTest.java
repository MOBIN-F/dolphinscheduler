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

package org.apache.dolphinscheduler.api.service.seatunnel;

import org.apache.dolphinscheduler.api.dto.seatunnel.SeatunnelClusterDTO;
import org.apache.dolphinscheduler.api.dto.seatunnel.SeatunnelSavepointResult;
import org.apache.dolphinscheduler.api.enums.Status;
import org.apache.dolphinscheduler.api.exceptions.ServiceException;
import org.apache.dolphinscheduler.common.enums.UserType;
import org.apache.dolphinscheduler.dao.entity.User;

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
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

public class SeatunnelClusterServiceTest {

    private static final String OVERVIEW = "{\"projectVersion\":\"2.3.13\",\"gitCommitAbbrev\":\"a399ae8\","
            + "\"totalSlot\":\"6\",\"unassignedSlot\":\"3\",\"runningJobs\":\"1\",\"finishedJobs\":\"4\","
            + "\"failedJobs\":\"2\",\"pendingJobs\":\"0\",\"cancelledJobs\":\"1\",\"workers\":\"2\"}";

    private static final String NODES = "[{\"isMaster\":\"true\",\"host\":\"127.0.0.1\",\"port\":\"5801\","
            + "\"processors\":\"8\",\"heap.memory.used\":\"168.9M\",\"heap.memory.max\":\"6.0G\","
            + "\"heap.memory.used/max\":\"2.75%\",\"load.process\":\"1.50%\",\"load.system\":\"59.93%\","
            + "\"thread.count\":\"136\",\"physical.memory.total\":\"24.0G\",\"physical.memory.free\":\"173.8M\"},"
            + "{\"isMaster\":\"false\",\"host\":\"127.0.0.1\",\"port\":\"5803\",\"processors\":\"8\","
            + "\"heap.memory.used/max\":\"1.86%\",\"load.process\":\"0.00%\",\"load.system\":\"0.00%\","
            + "\"thread.count\":\"122\"}]";

    private static final String JOBS = "[{\"jobId\":\"1166225544052736003\",\"jobName\":\"orders\","
            + "\"jobStatus\":\"RUNNING\",\"createTime\":\"2026-10-24 12:03:57\",\"startTime\":\"2026-10-24 12:17:00\","
            + "\"metrics\":{\"SourceReceivedCount\":\"757\",\"SinkWriteCount\":\"756\",\"SinkCommittedCount\":\"750\"}}]";

    private static final String METRICS = "# HELP cluster_info Cluster info\n"
            + "cluster_info{cluster=\"seatunnel\",hazelcastVersion=\"5.1\",master=\"127.0.0.1:5801\",} 1.0\n"
            + "node_count{cluster=\"seatunnel\",} 2.0\n";

    @TempDir
    Path home;

    private HttpServer server;

    private final AtomicInteger overviews = new AtomicInteger();

    private final AtomicReference<String> authorization = new AtomicReference<>();

    private String nodes = NODES;

    private final List<String> stops = new CopyOnWriteArrayList<>();

    @BeforeEach
    public void setUp() throws IOException {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/overview", exchange -> {
            overviews.incrementAndGet();
            authorization.set(exchange.getRequestHeaders().getFirst("Authorization"));
            respond(exchange, OVERVIEW);
        });
        server.createContext("/system-monitoring-information", exchange -> respond(exchange, nodes));
        server.createContext("/running-jobs", exchange -> respond(exchange, JOBS));
        server.createContext("/metrics", exchange -> respond(exchange, METRICS));
        server.createContext("/stop-job", exchange -> {
            String body = IOUtils.toString(exchange.getRequestBody(), StandardCharsets.UTF_8);
            stops.add(body);
            if (body.contains("\"jobId\":1,")) {
                byte[] error = "{\"status\":\"fail\",\"message\":\"job 1 is not running\"}"
                        .getBytes(StandardCharsets.UTF_8);
                exchange.sendResponseHeaders(400, error.length);
                try (OutputStream out = exchange.getResponseBody()) {
                    out.write(error);
                }
                return;
            }
            respond(exchange, "{\"jobId\":\"1166225544052736003\"}");
        });
        server.start();
        Path config = Files.createDirectories(home.resolve("config"));
        write(config.resolve("hazelcast-client.yaml"), "hazelcast-client:\n  network:\n    cluster-members:\n"
                + "      - 127.0.0.1:5801\n      - 127.0.0.1:5802\n      - 127.0.0.1:5803\n");
        write(config.resolve("hazelcast-master.yaml"),
                "hazelcast:\n  network:\n    port:\n      auto-increment: false\n      port: 5801\n");
        write(config.resolve("hazelcast-worker.yaml"),
                "hazelcast:\n  network:\n    port:\n      auto-increment: false\n      port: 5803\n");
        write(config.resolve("seatunnel.yaml"), "seatunnel:\n  engine:\n    http:\n      enable-http: true\n"
                + "      port: " + server.getAddress().getPort() + "\n");
    }

    @AfterEach
    public void after() {
        server.stop(0);
    }

    private static void write(Path file, String text) throws IOException {
        Files.write(file, text.getBytes(StandardCharsets.UTF_8));
    }

    private static void respond(HttpExchange exchange, String body) throws IOException {
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        exchange.sendResponseHeaders(200, bytes.length);
        try (OutputStream out = exchange.getResponseBody()) {
            out.write(bytes);
        }
    }

    private String url() {
        return "http://127.0.0.1:" + server.getAddress().getPort();
    }

    @Test
    public void testStopAJobWithASavepoint() {
        SeatunnelClusterServiceImpl service = new SeatunnelClusterServiceImpl(home.toString(), "");
        SeatunnelSavepointResult result = service.savepoint(admin(), "1166225544052736003");
        Assertions.assertTrue(result.isSuccess());
        Assertions.assertEquals(Collections.singletonList(
                "{\"jobId\":1166225544052736003,\"isStopWithSavePoint\":true}"), stops);

        ServiceException refused =
                Assertions.assertThrows(ServiceException.class, () -> service.savepoint(admin(), "1"));
        Assertions.assertEquals(Status.SEATUNNEL_SAVEPOINT_ERROR.getCode(), refused.getCode());
        Assertions.assertTrue(refused.getMessage().contains("job 1 is not running"), refused.getMessage());

        Assertions.assertThrows(ServiceException.class, () -> service.savepoint(admin(), "1;rm"));
        User user = admin();
        user.setUserType(UserType.GENERAL_USER);
        ServiceException denied = Assertions.assertThrows(ServiceException.class,
                () -> service.savepoint(user, "1166225544052736003"));
        Assertions.assertEquals(Status.SEATUNNEL_SAVEPOINT_NOT_AUTHORIZED.getCode(), denied.getCode());
        Assertions.assertEquals(2, stops.size());
    }

    @Test
    public void testStopAllTheRunningJobsWithASavepoint() {
        // the first node is down, the next one answers
        SeatunnelClusterServiceImpl service =
                new SeatunnelClusterServiceImpl(null, "http://127.0.0.1:1," + url());
        List<SeatunnelSavepointResult> results = service.savepointAll(admin());
        Assertions.assertEquals(1, results.size());
        Assertions.assertEquals("1166225544052736003", results.get(0).getJobId());
        Assertions.assertEquals("orders", results.get(0).getJobName());
        Assertions.assertTrue(results.get(0).isSuccess(), results.get(0).getMessage());

        Assertions.assertThrows(ServiceException.class,
                () -> new SeatunnelClusterServiceImpl(null, "").savepointAll(admin()));
    }

    private static User admin() {
        User user = new User();
        user.setUserName("admin");
        user.setUserType(UserType.ADMIN_USER);
        return user;
    }

    @Test
    public void testTheHealthOfTheCluster() {
        SeatunnelClusterDTO cluster = new SeatunnelClusterServiceImpl(home.toString(), "").cluster();

        Assertions.assertTrue(cluster.isConfigured());
        Assertions.assertNull(cluster.getMessage());
        Assertions.assertEquals(url(), cluster.getAnsweredBy());
        Assertions.assertEquals("127.0.0.1:5801", cluster.getActiveMaster());
        Assertions.assertTrue(cluster.isRolesFromConfig());

        SeatunnelClusterDTO.Overview overview = cluster.getOverview();
        Assertions.assertEquals("2.3.13", overview.getVersion());
        Assertions.assertEquals(6, overview.getTotalSlot());
        Assertions.assertEquals(3, overview.getUnassignedSlot());
        Assertions.assertEquals(2, overview.getWorkers());
        Assertions.assertEquals(2, overview.getFailedJobs());

        Assertions.assertEquals(3, cluster.getNodes().size());
        SeatunnelClusterDTO.Node master = cluster.getNodes().get(0);
        Assertions.assertTrue(master.isActive());
        Assertions.assertTrue(master.isOnline());
        Assertions.assertEquals(SeatunnelClusterDTO.Node.MASTER, master.getRole());
        Assertions.assertEquals(59.93, master.getSystemCpuLoad());
        Assertions.assertEquals(1.5, master.getProcessCpuLoad());
        Assertions.assertEquals(2.75, master.getHeapUsage());
        Assertions.assertEquals("6.0G", master.getHeapMax());
        Assertions.assertEquals(136, master.getThreads());
        Assertions.assertEquals("24.0G", master.getMetrics().get("physical.memory.total"));

        SeatunnelClusterDTO.Node worker = cluster.getNodes().get(1);
        Assertions.assertFalse(worker.isActive());
        Assertions.assertEquals(SeatunnelClusterDTO.Node.WORKER, worker.getRole());

        // in hazelcast-client.yaml, not in the cluster: the standby master is down
        SeatunnelClusterDTO.Node offline = cluster.getNodes().get(2);
        Assertions.assertFalse(offline.isOnline());
        Assertions.assertEquals(5802, offline.getPort());
        Assertions.assertEquals(SeatunnelClusterDTO.Node.MASTER, offline.getRole());

        Assertions.assertEquals(1, cluster.getRunningJobs().size());
        SeatunnelClusterDTO.Job job = cluster.getRunningJobs().get(0);
        Assertions.assertEquals("1166225544052736003", job.getJobId());
        Assertions.assertEquals(757L, job.getReadCount());
        Assertions.assertEquals(756L, job.getWriteCount());
        Assertions.assertEquals(750L, job.getCommittedCount());
        Assertions.assertEquals("2026-10-24 12:17:00", job.getStartTime());
    }

    @Test
    public void testTheActiveMasterFromTheMetrics() {
        nodes = NODES.replace("\"isMaster\":\"true\"", "\"isMaster\":\"false\"");
        SeatunnelClusterDTO cluster = new SeatunnelClusterServiceImpl(home.toString(), "").cluster();
        Assertions.assertEquals("127.0.0.1:5801", cluster.getActiveMaster());
        Assertions.assertTrue(cluster.getNodes().get(0).isActive());
    }

    @Test
    public void testSkipTheAddressesThatDoNotAnswer() throws Exception {
        String down = "http://127.0.0.1:" + freePort();
        SeatunnelClusterDTO cluster =
                new SeatunnelClusterServiceImpl(home.toString(), down + ", " + url() + "/").cluster();
        Assertions.assertEquals(url(), cluster.getAnsweredBy());
        Assertions.assertEquals(2, cluster.getEndpoints().size());
        Assertions.assertFalse(cluster.getEndpoints().get(0).isReachable());
        Assertions.assertNotNull(cluster.getEndpoints().get(0).getError());
        Assertions.assertTrue(cluster.getEndpoints().get(1).isReachable());

        SeatunnelClusterDTO none = new SeatunnelClusterServiceImpl(home.toString(), down).cluster();
        Assertions.assertTrue(none.isConfigured());
        Assertions.assertTrue(none.getMessage().startsWith("no REST address of the cluster answers: " + down),
                none.getMessage());
        Assertions.assertTrue(none.getNodes().isEmpty());
    }

    @Test
    public void testNotConfigured() {
        SeatunnelClusterDTO cluster = new SeatunnelClusterServiceImpl("", "").cluster();
        Assertions.assertFalse(cluster.isConfigured());
        Assertions.assertTrue(cluster.getMessage().contains("ai.seatunnel.home"));

        SeatunnelClusterServiceImpl.ClusterConfig config =
                SeatunnelClusterServiceImpl.ClusterConfig.read(home.toString(), "");
        Assertions.assertEquals(Collections.singletonList(url()), config.urls);
    }

    @Test
    public void testBasicAuthAndCache() throws Exception {
        write(home.resolve("config/seatunnel.yaml"), "seatunnel:\n  engine:\n    http:\n      enable-http: true\n"
                + "      port: " + server.getAddress().getPort() + "\n      enable-basic-auth: true\n"
                + "      basic-auth-username: admin\n      basic-auth-password: secret\n");
        SeatunnelClusterServiceImpl service = new SeatunnelClusterServiceImpl(home.toString(), "");
        service.cluster();
        Assertions.assertEquals("Basic YWRtaW46c2VjcmV0", authorization.get());
        service.cluster();
        Assertions.assertEquals(1, overviews.get(), "cached");

        write(home.resolve("config/seatunnel.yaml"),
                "seatunnel:\n  engine:\n    http:\n      enable-http: false\n");
        SeatunnelClusterDTO disabled = new SeatunnelClusterServiceImpl(home.toString(), "").cluster();
        Assertions.assertTrue(disabled.getMessage().contains("enable-http"));
    }

    @Test
    public void testBaseUrls() {
        Assertions.assertEquals(Arrays.asList("http://node01:8080", "http://node02:8080"),
                SeatunnelClusterServiceImpl.ClusterConfig.baseUrls(
                        Arrays.asList("node01:5801", "node02:5801", "node02:5802"), 8080));
        Assertions.assertEquals("127.0.0.1:5801", SeatunnelClusterServiceImpl.parseMaster(METRICS));
        Assertions.assertEquals(59.93, SeatunnelClusterServiceImpl.percent("59.93%"));
        Assertions.assertNull(SeatunnelClusterServiceImpl.percent("n/a"));
    }

    private static int freePort() throws IOException {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }
}
