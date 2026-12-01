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
import org.apache.dolphinscheduler.api.dto.seatunnel.SeatunnelRestoreCandidates;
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

    /** the threads of a node: two task groups of the running job, the threads of another job and of the node */
    private static final String THREADS =
            "[{\"threadName\":\"BlockingWorker-TaskGroupLocation{jobId=1166225544052736003, "
                    + "pipelineId=1, taskGroupId=2}\",\"classLoader\":\"x\"},"
                    + "{\"threadName\":\"BlockingWorker-TaskGroupLocation{jobId=1166225544052736003, pipelineId=1, "
                    + "taskGroupId=2}\"},"
                    + "{\"threadName\":\"BlockingWorker-TaskGroupLocation{jobId=1166225544052736003, pipelineId=1, "
                    + "taskGroupId=3}\"},"
                    + "{\"threadName\":\"BlockingWorker-TaskGroupLocation{jobId=42, pipelineId=1, taskGroupId=1}\"},"
                    + "{\"threadName\":\"hz.main.seaTunnel.task.thread-1\"},{\"threadName\":\"main\"}]";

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
        server.createContext("/running-threads", exchange -> respond(exchange, THREADS));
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

    /**
     * The restore of the jobs stopped before, as the tests of the cluster need it
     */
    private static final class Restores implements SeatunnelRestoreService {

        List<SeatunnelRestoreCandidates.Item> pending = new java.util.ArrayList<>();

        List<Integer> recordedTaskInstances;

        List<SeatunnelSavepointResult> recordedResults;

        @Override
        public List<Integer> runningSeatunnelTaskInstances() {
            return java.util.Arrays.asList(7, 8);
        }

        @Override
        public void recordBatch(User loginUser, List<Integer> taskInstanceIds, List<SeatunnelSavepointResult> results,
                                java.util.Map<String, SeatunnelClusterDTO.Job> jobs) {
            recordedTaskInstances = taskInstanceIds;
            recordedResults = results;
        }

        @Override
        public List<SeatunnelRestoreCandidates.Item> pendingRestores(User loginUser) {
            return pending;
        }

        @Override
        public SeatunnelRestoreCandidates candidates(User loginUser) {
            return new SeatunnelRestoreCandidates();
        }

        @Override
        public List<org.apache.dolphinscheduler.api.dto.seatunnel.SeatunnelRestoreResult> restore(User loginUser,
                                                                                                  java.util.Collection<Integer> workflowInstanceIds) {
            return java.util.Collections.emptyList();
        }
    }

    private static SeatunnelClusterServiceImpl withRestores(SeatunnelClusterServiceImpl service, Restores restores) {
        org.springframework.test.util.ReflectionTestUtils.setField(service, "restoreService", restores);
        return service;
    }

    @Test
    public void testStopTheChosenJobsWithASavepoint() {
        Restores restores = new Restores();
        SeatunnelClusterServiceImpl service = withRestores(new SeatunnelClusterServiceImpl(null, url()), restores);
        List<SeatunnelSavepointResult> results =
                service.savepointAll(admin(), java.util.Arrays.asList("1166225544052736003", "42"));
        // the running job is stopped, the other one does not run
        Assertions.assertEquals(2, results.size(), String.valueOf(results));
        SeatunnelSavepointResult gone = results.stream().filter(result -> "42".equals(result.getJobId()))
                .findFirst().orElseThrow(IllegalStateException::new);
        Assertions.assertFalse(gone.isSuccess());
        Assertions.assertEquals(1, stops.size());
        Assertions.assertTrue(stops.get(0).contains("1166225544052736003"), stops.get(0));
        // the tasks of the chosen jobs only (none found here), not every running task
        Assertions.assertTrue(restores.recordedTaskInstances.isEmpty(), String.valueOf(restores.recordedTaskInstances));
        Assertions.assertEquals(2, restores.recordedResults.size());

        // a chosen job which is not running: nothing is stopped
        stops.clear();
        Assertions.assertFalse(service.savepointAll(admin(), java.util.Collections.singletonList("42")).get(0)
                .isSuccess());
        Assertions.assertTrue(stops.isEmpty());
    }

    @Test
    public void testRestoreTheLastBatchBeforeStoppingSomeJobs() {
        Restores restores = new Restores();
        SeatunnelRestoreCandidates.Item item = new SeatunnelRestoreCandidates.Item();
        item.setJobId("9");
        item.setTaskName("orders_on_node02");
        item.setStatus(SeatunnelRestoreCandidates.Status.RESTORABLE);
        restores.pending.add(item);
        SeatunnelClusterServiceImpl service = withRestores(new SeatunnelClusterServiceImpl(null, url()), restores);
        ServiceException e = Assertions.assertThrows(ServiceException.class,
                () -> service.savepointAll(admin(), java.util.Collections.singletonList("1166225544052736003")));
        Assertions.assertEquals(Status.SEATUNNEL_SAVEPOINT_RESTORE_FIRST.getCode(), e.getCode());
        Assertions.assertTrue(e.getMessage().contains("orders_on_node02"), e.getMessage());
        Assertions.assertTrue(stops.isEmpty(), "nothing is stopped");

        // all the jobs can be stopped anyway, with every running task
        List<SeatunnelSavepointResult> results = service.savepointAll(admin(), java.util.Collections.emptyList());
        Assertions.assertEquals(1, results.size());
        Assertions.assertEquals(java.util.Arrays.asList(7, 8), restores.recordedTaskInstances);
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

    @Test
    public void testTheNodesOfTheJobs() {
        // one online node on the host of the REST address: its port and role
        nodes = "[" + NODES.substring(NODES.indexOf("{\"isMaster\":\"false\""));
        SeatunnelClusterDTO.Job job = new SeatunnelClusterServiceImpl(home.toString(), "").cluster()
                .getRunningJobs().get(0);
        Assertions.assertTrue(job.isEngineNodesComplete());
        Assertions.assertEquals(1, job.getEngineNodes().size());
        SeatunnelClusterDTO.EngineNode node = job.getEngineNodes().get(0);
        Assertions.assertEquals("127.0.0.1", node.getHost());
        Assertions.assertEquals(5803, node.getPort());
        Assertions.assertEquals(SeatunnelClusterDTO.Node.WORKER, node.getRole());
        // the task groups, not the threads
        Assertions.assertEquals(2, node.getTaskGroups());
    }

    @Test
    public void testTheNodesOfTheJobsOnAHostOfSeveralNodes() {
        // the master and the worker on the host: the address does not tell which one answered
        SeatunnelClusterDTO.EngineNode node = new SeatunnelClusterServiceImpl(home.toString(), "").cluster()
                .getRunningJobs().get(0).getEngineNodes().get(0);
        Assertions.assertEquals("127.0.0.1", node.getHost());
        Assertions.assertNull(node.getPort());
        Assertions.assertEquals(SeatunnelClusterDTO.Node.UNKNOWN, node.getRole());
    }

    @Test
    public void testTheNodesOfTheJobsWhenANodeDoesNotAnswer() throws Exception {
        // an online node of the cluster whose REST API can not be reached
        nodes = NODES.substring(0, NODES.length() - 1)
                + ",{\"isMaster\":\"false\",\"host\":\"worker.invalid\",\"port\":\"5803\"}]";
        SeatunnelClusterDTO.Job job = new SeatunnelClusterServiceImpl(home.toString(), "").cluster()
                .getRunningJobs().get(0);
        Assertions.assertFalse(job.isEngineNodesComplete());
        Assertions.assertEquals(1, job.getEngineNodes().size());

        // a configured address which does not answer is not a node of the cluster: the nodes are complete
        nodes = NODES;
        String down = "http://127.0.0.1:" + freePort();
        SeatunnelClusterDTO.Job other = new SeatunnelClusterServiceImpl(home.toString(), down + "," + url())
                .cluster().getRunningJobs().get(0);
        Assertions.assertTrue(other.isEngineNodesComplete());
        Assertions.assertEquals(1, other.getEngineNodes().size());
    }

    /**
     * A separated cluster: the configured address is a master, which runs no task; the worker is found in the nodes
     * of the cluster, on the http port of seatunnel.yaml
     */
    @Test
    public void testTheWorkersOfASeparatedCluster() throws Exception {
        HttpServer worker = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        worker.createContext("/running-threads", exchange -> respond(exchange, THREADS));
        worker.start();
        try {
            // the master answers without task threads
            server.removeContext("/running-threads");
            server.createContext("/running-threads",
                    exchange -> respond(exchange, "[{\"threadName\":\"seatunnel-coordinator-service-1\"},"
                            + "{\"threadName\":\"checkpoint-coordinator-1/1166225544052736003\"}]"));
            write(home.resolve("config").resolve("seatunnel.yaml"), "seatunnel:\n  engine:\n    http:\n"
                    + "      enable-http: true\n      port: " + worker.getAddress().getPort() + "\n");
            // the master only in rest-urls, like hazelcast-client.yaml of a separated cluster
            SeatunnelClusterDTO.Job job = new SeatunnelClusterServiceImpl(home.toString(), url()).cluster()
                    .getRunningJobs().get(0);
            Assertions.assertTrue(job.isEngineNodesComplete());
            Assertions.assertEquals(1, job.getEngineNodes().size(), String.valueOf(job.getEngineNodes()));
            Assertions.assertEquals("127.0.0.1", job.getEngineNodes().get(0).getHost());
            Assertions.assertEquals(2, job.getEngineNodes().get(0).getTaskGroups());
        } finally {
            worker.stop(0);
        }
    }

    @Test
    public void testTheAddressesOfTheNodes() {
        SeatunnelClusterServiceImpl.ClusterConfig config = new SeatunnelClusterServiceImpl.ClusterConfig(
                java.util.Arrays.asList("https://master1:8443", "https://down:8443"), java.util.Collections.emptyList(),
                null, null, null, false);
        // the scheme and the port of the configured addresses
        Assertions.assertEquals("https://worker1:8443", config.urlOf("worker1"));
        Assertions.assertEquals("https://[fe80::1]:8443", config.urlOf("fe80::1"));
        SeatunnelClusterDTO cluster = new SeatunnelClusterDTO();
        for (String[] member : new String[][]{{"master1", "true"}, {"worker1", "true"}, {"worker2", "false"}}) {
            SeatunnelClusterDTO.Node node = new SeatunnelClusterDTO.Node();
            node.setHost(member[0]);
            node.setOnline(Boolean.parseBoolean(member[1]));
            cluster.getNodes().add(node);
        }
        for (String[] address : new String[][]{{"https://master1:8443", "true"}, {"https://down:8443", "false"}}) {
            SeatunnelClusterDTO.Endpoint endpoint = new SeatunnelClusterDTO.Endpoint();
            endpoint.setUrl(address[0]);
            endpoint.setReachable(Boolean.parseBoolean(address[1]));
            cluster.getEndpoints().add(endpoint);
        }
        // the online nodes, then the configured addresses which answered, once each; not the offline node
        Assertions.assertEquals(java.util.Arrays.asList("https://master1:8443", "https://worker1:8443"),
                SeatunnelClusterServiceImpl.engineUrls(cluster, config));
        // the http port of seatunnel.yaml before the port of the configured addresses
        Assertions.assertEquals("http://w:8080", new SeatunnelClusterServiceImpl.ClusterConfig(
                java.util.Collections.singletonList("http://m:9000"), java.util.Collections.emptyList(), null, null,
                null, false, 8080).urlOf("w"));
    }

    @Test
    public void testTheTaskGroupsOfTheThreads() {
        java.util.Map<String, Integer> groups = SeatunnelClusterServiceImpl.taskGroups(THREADS);
        Assertions.assertEquals(2, groups.size(), groups.toString());
        Assertions.assertEquals(2, groups.get("1166225544052736003"));
        Assertions.assertEquals(1, groups.get("42"));
        // the threads shared by the jobs (task_execution_thread_share_mode = ALL) are not named after them
        Assertions.assertTrue(SeatunnelClusterServiceImpl
                .taskGroups("[{\"threadName\":\"hz.main.seaTunnel.task.thread-1\"}]").isEmpty());
        Assertions.assertTrue(SeatunnelClusterServiceImpl.taskGroups("[]").isEmpty());
        // e.g. the page of a proxy: the node is counted as not answering, the nodes are not complete
        Assertions.assertThrows(IllegalArgumentException.class,
                () -> SeatunnelClusterServiceImpl.taskGroups("not json"));
        Assertions.assertEquals("10.0.0.5", SeatunnelClusterServiceImpl.hostOf("http://10.0.0.5:8080"));
    }
}
