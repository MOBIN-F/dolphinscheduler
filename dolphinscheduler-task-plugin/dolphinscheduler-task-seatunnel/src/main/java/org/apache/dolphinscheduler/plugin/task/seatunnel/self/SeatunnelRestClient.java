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

import org.apache.dolphinscheduler.common.utils.JSONUtils;

import org.apache.commons.io.IOUtils;
import org.apache.commons.lang3.StringUtils;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.Reader;
import java.net.HttpURLConnection;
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
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import lombok.extern.slf4j.Slf4j;

import org.yaml.snakeyaml.Yaml;
import org.yaml.snakeyaml.constructor.SafeConstructor;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;

/**
 * Asks a SeaTunnel Zeta cluster about its jobs with its REST API ({@code seatunnel.engine.http}). Every node serves
 * it and forwards to the active master, so a node that is down is skipped: the next one answers.
 */
@Slf4j
public class SeatunnelRestClient {

    public static final int DEFAULT_HTTP_PORT = 8080;

    /**
     * The interval of the job progress of the client, {@code print-job-metrics-info-interval}
     */
    public static final int DEFAULT_METRICS_INTERVAL_SECONDS = 60;

    private static final int TIMEOUT_MILLIS = 5000;

    private final List<String> baseUrls;

    private final String authorization;

    private final int metricsIntervalSeconds;

    public SeatunnelRestClient(List<String> baseUrls, String authorization, int metricsIntervalSeconds) {
        this.baseUrls = baseUrls;
        this.authorization = authorization;
        this.metricsIntervalSeconds = metricsIntervalSeconds;
    }

    /**
     * @param seatunnelHome the SeaTunnel of the worker, its config tells the nodes and the http port of the cluster
     * @param urls          the base urls of the REST API separated by commas, instead of the ones of the config
     */
    public static SeatunnelRestClient of(String seatunnelHome, String urls) {
        Map<String, Object> engine = Collections.emptyMap();
        List<String> members = Collections.emptyList();
        if (StringUtils.isNotBlank(seatunnelHome)) {
            Path config = Paths.get(seatunnelHome, "config");
            engine = map(path(readYaml(config.resolve("seatunnel.yaml")), "seatunnel", "engine"));
            members = list(path(readYaml(config.resolve("hazelcast-client.yaml")), "hazelcast-client", "network",
                    "cluster-members"));
        }
        Map<String, Object> http = map(engine.get("http"));
        String authorization = null;
        if (Boolean.parseBoolean(String.valueOf(http.get("enable-basic-auth")))) {
            String credentials = http.get("basic-auth-username") + ":" + http.get("basic-auth-password");
            authorization = "Basic " + Base64.getEncoder().encodeToString(credentials.getBytes(StandardCharsets.UTF_8));
        }
        int interval = integer(engine.get("print-job-metrics-info-interval"), DEFAULT_METRICS_INTERVAL_SECONDS);
        if (StringUtils.isNotBlank(urls)) {
            return new SeatunnelRestClient(Arrays.stream(urls.split(","))
                    .map(String::trim)
                    .filter(StringUtils::isNotEmpty)
                    .map(url -> StringUtils.removeEnd(url, "/"))
                    .collect(Collectors.toList()), authorization, interval);
        }
        if (!http.isEmpty() && !Boolean.parseBoolean(String.valueOf(http.getOrDefault("enable-http", "true")))) {
            return new SeatunnelRestClient(Collections.emptyList(), authorization, interval);
        }
        int port = integer(http.get("port"), DEFAULT_HTTP_PORT);
        return new SeatunnelRestClient(baseUrls(members, port), authorization, interval);
    }

    /**
     * @param members the cluster-members of hazelcast-client.yaml, host:port
     * @return a url per host: the REST API is on the http port of a node, not on its hazelcast port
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

    public boolean isAvailable() {
        return !baseUrls.isEmpty();
    }

    public List<String> getBaseUrls() {
        return baseUrls;
    }

    public int getMetricsIntervalSeconds() {
        return metricsIntervalSeconds;
    }

    /**
     * @return the job, its status is {@link SeatunnelJobClient#NOT_FOUND} when the cluster does not know it
     * @throws IOException when no node answered, the message tells why for each node
     */
    public JobInfo jobInfo(long jobId) throws IOException {
        JsonNode node = JSONUtils.parseObject(request("GET", "/job-info/" + jobId, null));
        if (node == null) {
            throw new IOException("job-info of " + jobId + " is not JSON");
        }
        String status = text(node, "jobStatus");
        JsonNode metrics = node.get("metrics");
        return new JobInfo(jobId, status == null ? SeatunnelJobClient.NOT_FOUND : status,
                text(node, "startTime"), text(node, "finishTime"), text(node, "errorMsg"),
                count(metrics, "SourceReceivedCount"), count(metrics, "SinkWriteCount"),
                count(metrics, "SinkCommittedCount"));
    }

    /**
     * @throws IOException when no node answered
     */
    public List<SeatunnelJobClient.Job> runningJobs() throws IOException {
        JsonNode node = JSONUtils.parseObject(request("GET", "/running-jobs", null), JsonNode.class);
        List<SeatunnelJobClient.Job> jobs = new ArrayList<>();
        if (node instanceof ArrayNode) {
            for (JsonNode job : node) {
                String id = text(job, "jobId");
                if (id != null && StringUtils.isNumeric(id)) {
                    jobs.add(new SeatunnelJobClient.Job(Long.parseLong(id), text(job, "jobName"),
                            text(job, "jobStatus")));
                }
            }
        }
        return jobs;
    }

    /**
     * @throws IOException when no node answered
     */
    public void stopJob(long jobId) throws IOException {
        request("POST", "/stop-job", "{\"jobId\":" + jobId + ",\"isStopWithSavePoint\":false}");
    }

    /**
     * Stops the job with a savepoint, the cluster answers when the savepoint is done
     *
     * @param timeoutMillis how long to wait for the answer
     * @return false when the cluster took the request but did not answer in time, the savepoint may go on
     * @throws IOException when no node took the request or the cluster refused it
     */
    public boolean stopJobWithSavepoint(long jobId, int timeoutMillis) throws IOException {
        try {
            request("POST", "/stop-job", "{\"jobId\":" + jobId + ",\"isStopWithSavePoint\":true}",
                    timeoutMillis, true);
            return true;
        } catch (SocketTimeoutException e) {
            return false;
        }
    }

    /**
     * Sends the request to the nodes one after the other until one answers
     */
    private String request(String method, String path, String body) throws IOException {
        return request(method, path, body, TIMEOUT_MILLIS, false);
    }

    /**
     * @param once a node that took the request but did not answer in time ends it with a
     *             {@link SocketTimeoutException}: the request is not sent to the next node
     */
    private String request(String method, String path, String body, int readTimeoutMillis,
                           boolean once) throws IOException {
        if (baseUrls.isEmpty()) {
            throw new IOException("no REST address of the SeaTunnel cluster");
        }
        List<String> failures = new ArrayList<>();
        for (String baseUrl : baseUrls) {
            try {
                return send(baseUrl + path, method, body, readTimeoutMillis);
            } catch (SocketTimeoutException e) {
                if (once && e.getMessage() != null && e.getMessage().toLowerCase().contains("read")) {
                    throw e;
                }
                failures.add(baseUrl + " " + e.getClass().getSimpleName() + ": " + e.getMessage());
            } catch (IOException e) {
                failures.add(baseUrl + " " + e.getClass().getSimpleName() + ": " + e.getMessage());
            }
        }
        throw new IOException(String.join("; ", failures));
    }

    private String send(String url, String method, String body, int readTimeoutMillis) throws IOException {
        HttpURLConnection connection = (HttpURLConnection) new URL(url).openConnection();
        try {
            connection.setRequestMethod(method);
            connection.setConnectTimeout(TIMEOUT_MILLIS);
            connection.setReadTimeout(readTimeoutMillis);
            if (authorization != null) {
                connection.setRequestProperty("Authorization", authorization);
            }
            if (body != null) {
                connection.setDoOutput(true);
                connection.setRequestProperty("Content-Type", "application/json");
                try (OutputStream out = connection.getOutputStream()) {
                    out.write(body.getBytes(StandardCharsets.UTF_8));
                }
            }
            int code = connection.getResponseCode();
            if (code / 100 != 2) {
                throw new IOException("HTTP " + code + " " + StringUtils.abbreviate(read(connection.getErrorStream()),
                        200));
            }
            return read(connection.getInputStream());
        } finally {
            connection.disconnect();
        }
    }

    private static String read(InputStream in) throws IOException {
        if (in == null) {
            return "";
        }
        try (InputStream stream = in) {
            return IOUtils.toString(stream, StandardCharsets.UTF_8);
        }
    }

    private static String text(JsonNode node, String field) {
        JsonNode value = node == null ? null : node.get(field);
        return value == null || value.isNull() ? null : value.asText();
    }

    /**
     * @return the count of a metric of the job, -1 when the job has none yet
     */
    private static long count(JsonNode metrics, String name) {
        String value = text(metrics, name);
        if (value == null) {
            return -1;
        }
        try {
            return (long) Double.parseDouble(value);
        } catch (NumberFormatException e) {
            return -1;
        }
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
        return ((List<?>) node).stream().map(String::valueOf).collect(Collectors.toList());
    }

    private static int integer(Object value, int defaultValue) {
        try {
            return value == null ? defaultValue : Integer.parseInt(String.valueOf(value).trim());
        } catch (NumberFormatException e) {
            return defaultValue;
        }
    }

    public static final class JobInfo {

        private final long jobId;
        private final String status;
        private final String startTime;
        private final String finishTime;
        private final String errorMessage;
        private final long readCount;
        private final long writeCount;
        private final long committedCount;

        public JobInfo(long jobId, String status, String startTime, String finishTime, String errorMessage,
                       long readCount, long writeCount, long committedCount) {
            this.jobId = jobId;
            this.status = status;
            this.startTime = startTime;
            this.finishTime = finishTime;
            this.errorMessage = errorMessage;
            this.readCount = readCount;
            this.writeCount = writeCount;
            this.committedCount = committedCount;
        }

        public long getJobId() {
            return jobId;
        }

        public String getStatus() {
            return status;
        }

        public String getStartTime() {
            return startTime;
        }

        public String getFinishTime() {
            return finishTime;
        }

        public String getErrorMessage() {
            return errorMessage;
        }

        public long getReadCount() {
            return readCount;
        }

        public long getWriteCount() {
            return writeCount;
        }

        public long getCommittedCount() {
            return committedCount;
        }

        public boolean hasCounts() {
            return readCount >= 0 && writeCount >= 0 && committedCount >= 0;
        }
    }
}
