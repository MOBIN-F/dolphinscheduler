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

import org.apache.dolphinscheduler.ai.config.AiProperties;
import org.apache.dolphinscheduler.api.dto.seatunnel.SeatunnelClusterDTO;
import org.apache.dolphinscheduler.api.dto.seatunnel.SeatunnelRestoreCandidates;
import org.apache.dolphinscheduler.api.dto.seatunnel.SeatunnelSavepointResult;
import org.apache.dolphinscheduler.api.enums.Status;
import org.apache.dolphinscheduler.api.exceptions.ServiceException;
import org.apache.dolphinscheduler.common.enums.UserType;
import org.apache.dolphinscheduler.common.utils.JSONUtils;
import org.apache.dolphinscheduler.dao.entity.User;

import org.apache.commons.io.IOUtils;
import org.apache.commons.lang3.StringUtils;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.Reader;
import java.net.HttpURLConnection;
import java.net.InetAddress;
import java.net.SocketTimeoutException;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collections;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import lombok.extern.slf4j.Slf4j;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;
import org.yaml.snakeyaml.Yaml;
import org.yaml.snakeyaml.constructor.SafeConstructor;

import com.fasterxml.jackson.databind.JsonNode;

/**
 * Asks the REST API of the SeaTunnel Zeta cluster ({@code seatunnel.engine.http} of every node): every node answers
 * for the whole cluster, the first node that answers is used.
 */
@Slf4j
@Service
public class SeatunnelClusterServiceImpl implements SeatunnelClusterService {

    static final int DEFAULT_HTTP_PORT = 8080;

    private static final long CACHE_MILLIS = 10_000;

    private static final int TIMEOUT_MILLIS = 3000;

    /**
     * How long to wait for the answer of a savepoint, the cluster answers when it is done: the savepoint goes on after
     */
    private static final int SAVEPOINT_ANSWER_MILLIS = 15_000;

    private static final Pattern CLUSTER_MASTER = Pattern.compile("^cluster_info\\{[^}]*master=\"([^\"]+)\"",
            Pattern.MULTILINE);

    private static final ExecutorService PROBES = Executors.newCachedThreadPool(runnable -> {
        Thread thread = new Thread(runnable, "seatunnel-cluster-probe");
        thread.setDaemon(true);
        return thread;
    });

    private final String home;

    private final String restUrls;

    private volatile SeatunnelClusterDTO cached;

    /**
     * Records the "stop all with savepoint" for the restore, null in the tests
     */
    @Autowired(required = false)
    private SeatunnelRestoreService restoreService;

    /**
     * Finds the DolphinScheduler task instances of the running jobs, null in the tests
     */
    @Autowired(required = false)
    private SeatunnelJobLocator jobLocator;

    /**
     * The thread of a task of a job: {@code TaskExecutionService} names it after the task group it runs. A node
     * sharing its threads between the jobs (task_execution_thread_share_mode = ALL) does not name them.
     */
    private static final Pattern TASK_THREAD =
            Pattern.compile(
                    "^BlockingWorker-TaskGroupLocation\\{jobId=(\\d+), pipelineId=(\\d+), taskGroupId=(\\d+)\\}");

    @Autowired
    public SeatunnelClusterServiceImpl(AiProperties aiProperties) {
        this(aiProperties.getSeatunnel().getHome(), aiProperties.getSeatunnel().getRestUrls());
    }

    SeatunnelClusterServiceImpl(String home, String restUrls) {
        this.home = home;
        this.restUrls = restUrls;
    }

    @Override
    public SeatunnelClusterDTO cluster() {
        SeatunnelClusterDTO last = cached;
        if (last != null && System.currentTimeMillis() - last.getQueriedAt() < CACHE_MILLIS) {
            return last;
        }
        synchronized (this) {
            last = cached;
            if (last != null && System.currentTimeMillis() - last.getQueriedAt() < CACHE_MILLIS) {
                return last;
            }
            cached = query(ClusterConfig.read(home, restUrls));
            return cached;
        }
    }

    @Override
    public SeatunnelSavepointResult savepoint(User loginUser, String jobId) {
        checkAdmin(loginUser);
        if (!StringUtils.isNumeric(jobId)) {
            throw new ServiceException(Status.SEATUNNEL_SAVEPOINT_ERROR, jobId, "invalid job id");
        }
        SeatunnelSavepointResult result = stopWithSavepoint(config(), jobId, null);
        cached = null;
        if (!result.isSuccess()) {
            throw new ServiceException(Status.SEATUNNEL_SAVEPOINT_ERROR, jobId, result.getMessage());
        }
        return result;
    }

    @Override
    public List<SeatunnelSavepointResult> savepointAll(User loginUser, List<String> jobIds) {
        checkAdmin(loginUser);
        boolean some = jobIds != null && !jobIds.isEmpty();
        ClusterConfig config = config();
        List<SeatunnelClusterDTO.Job> jobs = null;
        List<String> failures = new ArrayList<>();
        for (String url : config.urls) {
            try {
                jobs = parseJobs(get(url + "/running-jobs", config.authorization));
                break;
            } catch (IOException e) {
                failures.add(url + " " + e.getMessage());
            }
        }
        if (jobs == null) {
            throw new ServiceException(Status.SEATUNNEL_SAVEPOINT_ERROR, "*",
                    "no REST address of the cluster answers: " + String.join("; ", failures));
        }
        if (some && restoreService != null) {
            // the restore knows the last batch only: the jobs of a previous batch would not be restored any more
            List<SeatunnelRestoreCandidates.Item> pending = restoreService.pendingRestores(loginUser);
            if (!pending.isEmpty()) {
                throw new ServiceException(Status.SEATUNNEL_SAVEPOINT_RESTORE_FIRST, pending.size(),
                        pending.stream().map(item -> StringUtils.defaultIfBlank(item.getTaskName(), item.getJobName()))
                                .limit(5).collect(Collectors.joining(", "))
                                + (pending.size() > 5 ? ", ..." : ""));
            }
        }
        // where the jobs run, for the restore: the cluster asked again, not the cache
        Map<String, SeatunnelClusterDTO.Job> located = new LinkedHashMap<>();
        try {
            for (SeatunnelClusterDTO.Job job : query(config).getRunningJobs()) {
                located.put(job.getJobId(), job);
            }
        } catch (Exception e) {
            log.warn("Find where the running SeaTunnel jobs run failed: {}", e.getMessage());
        }
        List<SeatunnelSavepointResult> results = new ArrayList<>();
        List<SeatunnelClusterDTO.Job> stopped = jobs;
        if (some) {
            Set<String> wanted = new LinkedHashSet<>(jobIds);
            stopped = jobs.stream().filter(job -> wanted.contains(job.getJobId())).collect(Collectors.toList());
            Set<String> running = jobs.stream().map(SeatunnelClusterDTO.Job::getJobId).collect(Collectors.toSet());
            wanted.stream().filter(jobId -> !running.contains(jobId))
                    .forEach(jobId -> results.add(new SeatunnelSavepointResult(jobId, null, false,
                            "the job does not run any more")));
        }
        // before the stop: the tasks of the jobs stop with them
        List<Integer> taskInstanceIds;
        if (restoreService == null) {
            taskInstanceIds = Collections.emptyList();
        } else if (some) {
            // the tasks of these jobs only: the other tasks keep running
            taskInstanceIds = stopped.stream().map(job -> located.get(job.getJobId()))
                    .filter(job -> job != null && job.getTaskInstanceId() != null)
                    .map(SeatunnelClusterDTO.Job::getTaskInstanceId).distinct().collect(Collectors.toList());
        } else {
            taskInstanceIds = restoreService.runningSeatunnelTaskInstances();
        }
        List<CompletableFuture<SeatunnelSavepointResult>> savepoints = stopped.stream()
                .filter(job -> StringUtils.isNumeric(job.getJobId()))
                .map(job -> CompletableFuture.supplyAsync(
                        () -> stopWithSavepoint(config, job.getJobId(), job.getJobName()), PROBES))
                .collect(Collectors.toList());
        savepoints.stream().map(CompletableFuture::join).forEach(results::add);
        cached = null;
        log.info("User {} stopped {} jobs of the SeaTunnel cluster with a savepoint{}: {}", loginUser.getUserName(),
                results.size(), some ? " (" + jobIds.size() + " chosen)" : "", results);
        if (restoreService != null) {
            restoreService.recordBatch(loginUser, taskInstanceIds, results, located);
        }
        return results;
    }

    private ClusterConfig config() {
        ClusterConfig config = ClusterConfig.read(home, restUrls);
        if (config.urls.isEmpty()) {
            throw new ServiceException(Status.SEATUNNEL_SAVEPOINT_ERROR, "*", config.disabled
                    ? "http.enable-http is false in seatunnel.yaml of " + home
                    : "set ai.seatunnel.home (the SeaTunnel of the api server) or ai.seatunnel.rest-urls");
        }
        return config;
    }

    private static void checkAdmin(User loginUser) {
        if (loginUser == null || loginUser.getUserType() != UserType.ADMIN_USER) {
            throw new ServiceException(Status.SEATUNNEL_SAVEPOINT_NOT_AUTHORIZED);
        }
    }

    /**
     * Sends the stop to the nodes one after the other until one takes it
     */
    static SeatunnelSavepointResult stopWithSavepoint(ClusterConfig config, String jobId, String jobName) {
        String body = "{\"jobId\":" + jobId + ",\"isStopWithSavePoint\":true}";
        List<String> failures = new ArrayList<>();
        for (String url : config.urls) {
            try {
                post(url + "/stop-job", body, config.authorization, SAVEPOINT_ANSWER_MILLIS);
                log.info("Stopped the SeaTunnel job {} with a savepoint through {}", jobId, url);
                return new SeatunnelSavepointResult(jobId, jobName, true, "savepoint done");
            } catch (SocketTimeoutException e) {
                if (e.getMessage() != null && e.getMessage().toLowerCase().contains("read")) {
                    log.info("Stop the SeaTunnel job {} with a savepoint through {}: it goes on", jobId, url);
                    return new SeatunnelSavepointResult(jobId, jobName, true, "savepoint in progress");
                }
                failures.add(url + " " + e.getMessage());
            } catch (HttpError e) {
                // the cluster answered: the next node would answer the same
                log.warn("Stop the SeaTunnel job {} with a savepoint through {} failed: {}", jobId, url,
                        e.getMessage());
                return new SeatunnelSavepointResult(jobId, jobName, false, e.getMessage());
            } catch (IOException e) {
                failures.add(url + " " + e.getClass().getSimpleName() + ": " + e.getMessage());
            }
        }
        return new SeatunnelSavepointResult(jobId, jobName, false,
                "no REST address of the cluster answers: " + String.join("; ", failures));
    }

    private static void post(String url, String body, String authorization, int readTimeoutMillis) throws IOException {
        HttpURLConnection connection = (HttpURLConnection) new URL(url).openConnection();
        try {
            connection.setRequestMethod("POST");
            connection.setConnectTimeout(TIMEOUT_MILLIS);
            connection.setReadTimeout(readTimeoutMillis);
            if (authorization != null) {
                connection.setRequestProperty("Authorization", authorization);
            }
            connection.setDoOutput(true);
            connection.setRequestProperty("Content-Type", "application/json");
            try (OutputStream out = connection.getOutputStream()) {
                out.write(body.getBytes(StandardCharsets.UTF_8));
            }
            int code = connection.getResponseCode();
            if (code / 100 != 2) {
                String error = "";
                InputStream errorStream = connection.getErrorStream();
                if (errorStream != null) {
                    try (InputStream in = errorStream) {
                        error = IOUtils.toString(in, StandardCharsets.UTF_8);
                    }
                }
                throw new HttpError("HTTP " + code + " " + StringUtils.abbreviate(error, 300));
            }
        } finally {
            connection.disconnect();
        }
    }

    /**
     * The cluster answered with an error
     */
    private static final class HttpError extends IOException {

        HttpError(String message) {
            super(message);
        }
    }

    SeatunnelClusterDTO query(ClusterConfig config) {
        SeatunnelClusterDTO cluster = new SeatunnelClusterDTO();
        cluster.setQueriedAt(System.currentTimeMillis());
        if (config.urls.isEmpty()) {
            cluster.setMessage(config.disabled
                    ? "http.enable-http is false in seatunnel.yaml of " + home
                    : "set ai.seatunnel.home (the SeaTunnel of the api server) or ai.seatunnel.rest-urls");
            return cluster;
        }
        cluster.setConfigured(true);

        // every node at the same time: which ones answer
        List<CompletableFuture<String>> probes = config.urls.stream()
                .map(url -> CompletableFuture.supplyAsync(() -> {
                    try {
                        return get(url + "/overview", config.authorization);
                    } catch (IOException e) {
                        throw new IllegalStateException(e.getClass().getSimpleName() + ": " + e.getMessage(), e);
                    }
                }, PROBES))
                .collect(Collectors.toList());
        String overview = null;
        for (int i = 0; i < config.urls.size(); i++) {
            SeatunnelClusterDTO.Endpoint endpoint = new SeatunnelClusterDTO.Endpoint();
            endpoint.setUrl(config.urls.get(i));
            try {
                String body = probes.get(i).join();
                endpoint.setReachable(true);
                if (overview == null) {
                    overview = body;
                    cluster.setAnsweredBy(endpoint.getUrl());
                }
            } catch (Exception e) {
                Throwable cause = e.getCause() != null ? e.getCause() : e;
                endpoint.setError(cause.getMessage());
            }
            cluster.getEndpoints().add(endpoint);
        }
        if (overview == null) {
            cluster.setMessage("no REST address of the cluster answers: " + cluster.getEndpoints().stream()
                    .map(endpoint -> endpoint.getUrl() + " " + endpoint.getError())
                    .collect(Collectors.joining("; ")));
            return cluster;
        }
        cluster.setOverview(parseOverview(overview));

        String url = cluster.getAnsweredBy();
        try {
            cluster.setNodes(parseNodes(get(url + "/system-monitoring-information", config.authorization)));
        } catch (IOException e) {
            log.warn("Query the nodes of the SeaTunnel cluster from {} failed: {}", url, e.getMessage());
        }
        for (SeatunnelClusterDTO.Node node : cluster.getNodes()) {
            if (node.isActive()) {
                cluster.setActiveMaster(node.getHost() + ":" + node.getPort());
            }
        }
        if (cluster.getActiveMaster() == null) {
            try {
                cluster.setActiveMaster(parseMaster(get(url + "/metrics", config.authorization)));
            } catch (IOException e) {
                log.debug("Query the metrics of the SeaTunnel cluster from {} failed", url, e);
            }
        }
        cluster.setRolesFromConfig(config.masterPort != null || config.workerPort != null);
        for (SeatunnelClusterDTO.Node node : cluster.getNodes()) {
            node.setRole(config.role(node.getPort()));
            if (!node.isActive() && cluster.getActiveMaster() != null
                    && config.sameMember(cluster.getActiveMaster(), node.getHost(), node.getPort())) {
                node.setActive(true);
            }
        }
        cluster.getNodes().addAll(offlineNodes(config, cluster.getNodes()));
        try {
            cluster.setRunningJobs(parseJobs(get(url + "/running-jobs", config.authorization)));
        } catch (IOException e) {
            log.warn("Query the running jobs of the SeaTunnel cluster from {} failed: {}", url, e.getMessage());
        }
        if (!cluster.getRunningJobs().isEmpty()) {
            setEngineNodes(cluster, config);
            if (jobLocator != null) {
                try {
                    jobLocator.locate(cluster.getRunningJobs());
                } catch (Exception e) {
                    log.warn("Find the task instances of the running SeaTunnel jobs failed: {}", e.getMessage());
                }
            }
        }
        return cluster;
    }

    /**
     * The nodes running the tasks of each job, from the threads of every node: the REST API of a node tells its own
     * threads only
     */
    private void setEngineNodes(SeatunnelClusterDTO cluster, ClusterConfig config) {
        List<String> urls = engineUrls(cluster, config);
        boolean complete = true;
        List<CompletableFuture<String>> threads = urls.stream()
                .map(url -> CompletableFuture.supplyAsync(() -> {
                    try {
                        return get(url + "/running-threads", config.authorization);
                    } catch (IOException e) {
                        throw new IllegalStateException(e.getMessage(), e);
                    }
                }, PROBES))
                .collect(Collectors.toList());
        Map<String, Map<String, Integer>> byUrl = new LinkedHashMap<>();
        for (int i = 0; i < urls.size(); i++) {
            try {
                byUrl.put(urls.get(i), taskGroups(threads.get(i).join()));
            } catch (Exception e) {
                complete = false;
                log.debug("Query the threads of the SeaTunnel node {} failed", urls.get(i), e);
            }
        }
        for (SeatunnelClusterDTO.Job job : cluster.getRunningJobs()) {
            for (Map.Entry<String, Map<String, Integer>> node : byUrl.entrySet()) {
                Integer taskGroups = node.getValue().get(job.getJobId());
                if (taskGroups != null) {
                    job.getEngineNodes().add(engineNode(node.getKey(), taskGroups, cluster.getNodes(), config));
                }
            }
            job.setEngineNodesComplete(complete);
        }
    }

    /**
     * The REST addresses of the nodes which may run tasks: the online nodes of the cluster, which are the workers of
     * a separated cluster (its masters run no task, the configured addresses are often the masters only), and the
     * configured addresses which answered, for a node whose address in the cluster is not reachable
     */
    static List<String> engineUrls(SeatunnelClusterDTO cluster, ClusterConfig config) {
        List<String> urls = new ArrayList<>();
        for (SeatunnelClusterDTO.Node node : cluster.getNodes()) {
            if (node.isOnline() && StringUtils.isNotBlank(node.getHost())) {
                add(urls, config.urlOf(node.getHost()), config);
            }
        }
        for (SeatunnelClusterDTO.Endpoint endpoint : cluster.getEndpoints()) {
            if (endpoint.isReachable()) {
                add(urls, endpoint.getUrl(), config);
            }
        }
        return urls;
    }

    private static void add(List<String> urls, String url, ClusterConfig config) {
        if (urls.stream().noneMatch(known -> config.sameUrl(known, url))) {
            urls.add(url);
        }
    }

    /**
     * @return the task groups of each job running on a node, from the answer of its /running-threads
     */
    static Map<String, Integer> taskGroups(String json) {
        JsonNode array = JSONUtils.parseObject(json, JsonNode.class);
        Map<String, Set<String>> groups = new LinkedHashMap<>();
        if (array != null && array.isArray()) {
            for (JsonNode thread : array) {
                String name = text(thread, "threadName");
                Matcher matcher = name == null ? null : TASK_THREAD.matcher(name);
                if (matcher != null && matcher.find()) {
                    groups.computeIfAbsent(matcher.group(1), job -> new LinkedHashSet<>())
                            .add(matcher.group(2) + "-" + matcher.group(3));
                }
            }
        }
        Map<String, Integer> counts = new LinkedHashMap<>();
        groups.forEach((job, locations) -> counts.put(job, locations.size()));
        return counts;
    }

    /**
     * @param url the REST address of the node, one per host
     * @return the node of the address: its port and role when one online node of the cluster is on that host
     */
    static SeatunnelClusterDTO.EngineNode engineNode(String url, int taskGroups, List<SeatunnelClusterDTO.Node> nodes,
                                                     ClusterConfig config) {
        String host = hostOf(url);
        SeatunnelClusterDTO.EngineNode engineNode = new SeatunnelClusterDTO.EngineNode();
        engineNode.setHost(host);
        engineNode.setTaskGroups(taskGroups);
        engineNode.setRole(SeatunnelClusterDTO.Node.UNKNOWN);
        List<SeatunnelClusterDTO.Node> onHost = nodes.stream()
                .filter(SeatunnelClusterDTO.Node::isOnline)
                .filter(node -> config.sameHost(host, node.getHost()))
                .collect(Collectors.toList());
        if (onHost.size() == 1) {
            engineNode.setHost(onHost.get(0).getHost());
            engineNode.setPort(onHost.get(0).getPort());
            engineNode.setRole(onHost.get(0).getRole());
        }
        return engineNode;
    }

    static String hostOf(String url) {
        try {
            return new URL(url).getHost();
        } catch (IOException e) {
            return url;
        }
    }

    /**
     * @return the members of hazelcast-client.yaml that are not in the cluster
     */
    private static List<SeatunnelClusterDTO.Node> offlineNodes(ClusterConfig config,
                                                               List<SeatunnelClusterDTO.Node> online) {
        List<SeatunnelClusterDTO.Node> offline = new ArrayList<>();
        for (String member : config.members) {
            int colon = member.lastIndexOf(':');
            if (colon <= 0 || member.indexOf(']') > colon) {
                continue;
            }
            String host = member.substring(0, colon);
            Integer port = integer(member.substring(colon + 1));
            if (port == null) {
                continue;
            }
            boolean found = online.stream()
                    .anyMatch(node -> port.equals(node.getPort()) && config.sameHost(host, node.getHost()));
            if (!found) {
                SeatunnelClusterDTO.Node node = new SeatunnelClusterDTO.Node();
                node.setHost(host);
                node.setPort(port);
                node.setRole(config.role(port));
                node.setOnline(false);
                offline.add(node);
            }
        }
        return offline;
    }

    static SeatunnelClusterDTO.Overview parseOverview(String json) {
        JsonNode node = JSONUtils.parseObject(json, JsonNode.class);
        SeatunnelClusterDTO.Overview overview = new SeatunnelClusterDTO.Overview();
        if (node == null) {
            return overview;
        }
        overview.setVersion(text(node, "projectVersion"));
        overview.setTotalSlot(integer(text(node, "totalSlot")));
        overview.setUnassignedSlot(integer(text(node, "unassignedSlot")));
        overview.setWorkers(integer(text(node, "workers")));
        overview.setRunningJobs(integer(text(node, "runningJobs")));
        overview.setPendingJobs(integer(text(node, "pendingJobs")));
        overview.setFinishedJobs(integer(text(node, "finishedJobs")));
        overview.setFailedJobs(integer(text(node, "failedJobs")));
        overview.setCancelledJobs(integer(text(node, "cancelledJobs")));
        return overview;
    }

    static List<SeatunnelClusterDTO.Node> parseNodes(String json) {
        JsonNode array = JSONUtils.parseObject(json, JsonNode.class);
        List<SeatunnelClusterDTO.Node> nodes = new ArrayList<>();
        if (array == null || !array.isArray()) {
            return nodes;
        }
        for (JsonNode member : array) {
            Map<String, String> metrics = new LinkedHashMap<>();
            Iterator<Map.Entry<String, JsonNode>> fields = member.fields();
            while (fields.hasNext()) {
                Map.Entry<String, JsonNode> field = fields.next();
                metrics.put(field.getKey(), field.getValue().asText());
            }
            SeatunnelClusterDTO.Node node = new SeatunnelClusterDTO.Node();
            node.setHost(metrics.get("host"));
            node.setPort(integer(metrics.get("port")));
            node.setActive(Boolean.parseBoolean(metrics.get("isMaster")));
            node.setOnline(true);
            node.setRole(SeatunnelClusterDTO.Node.UNKNOWN);
            node.setProcessors(integer(metrics.get("processors")));
            node.setProcessCpuLoad(percent(metrics.get("load.process")));
            node.setSystemCpuLoad(percent(metrics.get("load.system")));
            node.setHeapUsage(percent(metrics.get("heap.memory.used/max")));
            node.setHeapUsed(metrics.get("heap.memory.used"));
            node.setHeapMax(metrics.get("heap.memory.max"));
            node.setPhysicalMemoryTotal(metrics.get("physical.memory.total"));
            node.setPhysicalMemoryFree(metrics.get("physical.memory.free"));
            node.setThreads(integer(metrics.get("thread.count")));
            node.setMetrics(metrics);
            nodes.add(node);
        }
        return nodes;
    }

    /**
     * @param metrics the Prometheus metrics of a node, {@code cluster_info{...,master="host:port",} 1.0}
     */
    static String parseMaster(String metrics) {
        Matcher matcher = CLUSTER_MASTER.matcher(metrics);
        return matcher.find() ? matcher.group(1) : null;
    }

    static List<SeatunnelClusterDTO.Job> parseJobs(String json) {
        JsonNode array = JSONUtils.parseObject(json, JsonNode.class);
        List<SeatunnelClusterDTO.Job> jobs = new ArrayList<>();
        if (array == null || !array.isArray()) {
            return jobs;
        }
        for (JsonNode item : array) {
            SeatunnelClusterDTO.Job job = new SeatunnelClusterDTO.Job();
            job.setJobId(text(item, "jobId"));
            job.setJobName(text(item, "jobName"));
            job.setJobStatus(text(item, "jobStatus"));
            job.setCreateTime(text(item, "createTime"));
            job.setStartTime(text(item, "startTime"));
            JsonNode metrics = item.get("metrics");
            job.setReadCount(count(text(metrics, "SourceReceivedCount")));
            job.setWriteCount(count(text(metrics, "SinkWriteCount")));
            job.setCommittedCount(count(text(metrics, "SinkCommittedCount")));
            jobs.add(job);
        }
        return jobs;
    }

    private static String get(String url, String authorization) throws IOException {
        HttpURLConnection connection = (HttpURLConnection) new URL(url).openConnection();
        try {
            connection.setConnectTimeout(TIMEOUT_MILLIS);
            connection.setReadTimeout(TIMEOUT_MILLIS);
            if (authorization != null) {
                connection.setRequestProperty("Authorization", authorization);
            }
            int code = connection.getResponseCode();
            if (code / 100 != 2) {
                throw new IOException("HTTP " + code);
            }
            try (InputStream in = connection.getInputStream()) {
                return IOUtils.toString(in, StandardCharsets.UTF_8);
            }
        } finally {
            connection.disconnect();
        }
    }

    private static String text(JsonNode node, String field) {
        JsonNode value = node == null ? null : node.get(field);
        return value == null || value.isNull() ? null : value.asText();
    }

    static Integer integer(String value) {
        try {
            return value == null ? null : Integer.valueOf(value.trim());
        } catch (NumberFormatException e) {
            return null;
        }
    }

    private static Long count(String value) {
        try {
            return value == null ? null : (long) Double.parseDouble(value);
        } catch (NumberFormatException e) {
            return null;
        }
    }

    /**
     * @param value e.g. 59.93%
     */
    static Double percent(String value) {
        if (value == null) {
            return null;
        }
        try {
            return Double.valueOf(StringUtils.removeEnd(value.trim(), "%"));
        } catch (NumberFormatException e) {
            return null;
        }
    }

    /**
     * The REST addresses and the members of the cluster, from the config of SeaTunnel on the api server
     */
    static final class ClusterConfig {

        final List<String> urls;
        final List<String> members;
        final String authorization;
        final Integer masterPort;
        final Integer workerPort;
        final boolean disabled;
        /**
         * The scheme and the http port of the REST API of every node, for the nodes found in the cluster: the
         * addresses of the config may be the masters only, e.g. hazelcast-client.yaml
         */
        final String scheme;
        final int httpPort;
        private final Map<String, String> addresses = new LinkedHashMap<>();

        ClusterConfig(List<String> urls, List<String> members, String authorization, Integer masterPort,
                      Integer workerPort, boolean disabled) {
            this(urls, members, authorization, masterPort, workerPort, disabled, null);
        }

        ClusterConfig(List<String> urls, List<String> members, String authorization, Integer masterPort,
                      Integer workerPort, boolean disabled, Integer httpPort) {
            this.urls = urls;
            this.members = members;
            this.authorization = authorization;
            this.masterPort = masterPort;
            this.workerPort = workerPort;
            this.disabled = disabled;
            // without seatunnel.yaml: the scheme and the port of the first configured address
            URL first = null;
            try {
                first = urls.isEmpty() ? null : new URL(urls.get(0));
            } catch (IOException e) {
                // not a url, the defaults
            }
            this.scheme = first == null ? "http" : first.getProtocol();
            this.httpPort = httpPort != null ? httpPort
                    : first != null && first.getPort() > 0 ? first.getPort() : DEFAULT_HTTP_PORT;
        }

        /**
         * @return the REST address of a node of the cluster
         */
        String urlOf(String host) {
            String name = host.contains(":") && !host.startsWith("[") ? "[" + host + "]" : host;
            return scheme + "://" + name + ":" + httpPort;
        }

        /**
         * @return whether two REST addresses are the same node: the same port on the same host
         */
        boolean sameUrl(String a, String b) {
            try {
                URL left = new URL(a);
                URL right = new URL(b);
                return left.getPort() == right.getPort() && sameHost(left.getHost(), right.getHost());
            } catch (IOException e) {
                return a.equals(b);
            }
        }

        static ClusterConfig read(String home, String restUrls) {
            Map<String, Object> http = Collections.emptyMap();
            List<String> members = Collections.emptyList();
            Integer masterPort = null;
            Integer workerPort = null;
            if (StringUtils.isNotBlank(home)) {
                Path config = Paths.get(home, "config");
                http = map(path(readYaml(config.resolve("seatunnel.yaml")), "seatunnel", "engine", "http"));
                members = list(path(readYaml(config.resolve("hazelcast-client.yaml")), "hazelcast-client", "network",
                        "cluster-members"));
                masterPort = port(readYaml(config.resolve("hazelcast-master.yaml")));
                workerPort = port(readYaml(config.resolve("hazelcast-worker.yaml")));
                if (masterPort != null && masterPort.equals(workerPort)) {
                    // a hybrid cluster: every node is both
                    workerPort = null;
                }
            }
            String authorization = null;
            if (Boolean.parseBoolean(String.valueOf(http.get("enable-basic-auth")))) {
                String credentials = http.get("basic-auth-username") + ":" + http.get("basic-auth-password");
                authorization =
                        "Basic " + Base64.getEncoder().encodeToString(credentials.getBytes(StandardCharsets.UTF_8));
            }
            if (StringUtils.isNotBlank(restUrls)) {
                List<String> urls = Arrays.stream(restUrls.split(","))
                        .map(String::trim)
                        .filter(StringUtils::isNotEmpty)
                        .map(url -> StringUtils.removeEnd(url, "/"))
                        .distinct()
                        .collect(Collectors.toList());
                return new ClusterConfig(urls, members, authorization, masterPort, workerPort, false,
                        integer(String.valueOf(http.get("port"))));
            }
            boolean disabled = !http.isEmpty()
                    && !Boolean.parseBoolean(String.valueOf(http.getOrDefault("enable-http", "true")));
            Integer httpPort = integer(String.valueOf(http.get("port")));
            int port = httpPort == null ? DEFAULT_HTTP_PORT : httpPort;
            List<String> urls = disabled ? Collections.emptyList() : baseUrls(members, port);
            return new ClusterConfig(urls, members, authorization, masterPort, workerPort, disabled, port);
        }

        /**
         * @return a url per host of the members: the REST API is on the http port of a node
         */
        static List<String> baseUrls(List<String> members, int port) {
            Set<String> hosts = new LinkedHashSet<>();
            for (String member : members) {
                String host = member.trim();
                if (host.startsWith("[")) {
                    host = host.substring(0, host.indexOf(']') + 1);
                } else if (host.indexOf(':') == host.lastIndexOf(':') && host.contains(":")) {
                    host = host.substring(0, host.indexOf(':'));
                }
                if (!host.isEmpty()) {
                    hosts.add(host);
                }
            }
            return hosts.stream().map(host -> "http://" + host + ":" + port).collect(Collectors.toList());
        }

        String role(Integer port) {
            if (port == null) {
                return SeatunnelClusterDTO.Node.UNKNOWN;
            }
            if (port.equals(masterPort)) {
                return SeatunnelClusterDTO.Node.MASTER;
            }
            if (port.equals(workerPort)) {
                return SeatunnelClusterDTO.Node.WORKER;
            }
            // a separated cluster has masters and workers only, e.g. a second master on another port of a machine
            if (workerPort != null) {
                return SeatunnelClusterDTO.Node.MASTER;
            }
            if (masterPort != null) {
                return SeatunnelClusterDTO.Node.WORKER;
            }
            return SeatunnelClusterDTO.Node.UNKNOWN;
        }

        /**
         * @param address host:port
         */
        boolean sameMember(String address, String host, Integer port) {
            int colon = address.lastIndexOf(':');
            return colon > 0 && port != null && String.valueOf(port).equals(address.substring(colon + 1))
                    && sameHost(address.substring(0, colon), host);
        }

        boolean sameHost(String a, String b) {
            if (a == null || b == null) {
                return false;
            }
            return a.equalsIgnoreCase(b) || address(a).equals(address(b));
        }

        private String address(String host) {
            return addresses.computeIfAbsent(host.toLowerCase(), name -> {
                try {
                    return InetAddress.getByName(name).getHostAddress();
                } catch (IOException e) {
                    return name;
                }
            });
        }

        private static Integer port(Object hazelcastYaml) {
            Object port = path(hazelcastYaml, "hazelcast", "network", "port");
            if (port instanceof Map) {
                port = ((Map<?, ?>) port).get("port");
            }
            return port == null ? null : integer(String.valueOf(port));
        }

        private static Object readYaml(Path file) {
            if (!Files.isRegularFile(file)) {
                return null;
            }
            try (Reader reader = Files.newBufferedReader(file, StandardCharsets.UTF_8)) {
                return new Yaml(new SafeConstructor()).load(reader);
            } catch (Exception e) {
                log.warn("Read {} failed: {}", file, e.getMessage());
                return null;
            }
        }

        private static Object path(Object yaml, String... keys) {
            Object node = yaml;
            for (String key : keys) {
                node = map(node).get(key);
            }
            return node;
        }

        @SuppressWarnings("unchecked")
        private static Map<String, Object> map(Object node) {
            return node instanceof Map ? (Map<String, Object>) node : Collections.emptyMap();
        }

        private static List<String> list(Object node) {
            if (!(node instanceof List)) {
                return Collections.emptyList();
            }
            return ((List<?>) node).stream().map(String::valueOf).map(String::trim).collect(Collectors.toList());
        }
    }
}
