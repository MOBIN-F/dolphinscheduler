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
import org.apache.dolphinscheduler.plugin.task.api.TaskExecutionContext;
import org.apache.dolphinscheduler.plugin.task.seatunnel.SeatunnelEnvironment;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import lombok.extern.slf4j.Slf4j;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

/**
 * Asks a SeaTunnel Zeta cluster about its jobs with the client of the worker ({@code seatunnel.sh -j / -l / -can}).
 * The client connects to every member of {@code hazelcast-client.yaml}, so it reaches the new master after a master
 * switch.
 */
@Slf4j
public class SeatunnelJobClient {

    /**
     * The status of a job the cluster does not know
     */
    public static final String NOT_FOUND = "NOT_FOUND";

    /**
     * The name of a job without job.name and -n
     */
    public static final String DEFAULT_JOB_NAME = "SeaTunnel_Job";

    /**
     * The status of a job while a new master restores it after a master switch, the job may go on
     */
    public static final String UNKNOWABLE = "UNKNOWABLE";

    /**
     * The status of a job stopped with a savepoint, a job submitted with {@code -r <its id>} restores it
     */
    public static final String SAVEPOINT_DONE = "SAVEPOINT_DONE";

    /**
     * Not UNKNOWABLE: SeaTunnel tells it for a while after a master switch, then RUNNING again
     */
    private static final Set<String> ENDED_STATUSES = new HashSet<>(
            Arrays.asList("FINISHED", "FAILED", "CANCELED", "SAVEPOINT_DONE"));

    private static final String STATUSES =
            "INITIALIZING|CREATED|PENDING|SCHEDULED|RUNNING|FAILING|DOING_SAVEPOINT|CANCELING|"
                    + "FAILED|CANCELED|FINISHED|SAVEPOINT_DONE|UNKNOWABLE";

    private static final Pattern CLIENT_EXIT_REASON =
            Pattern.compile("ClientJobProxy\\s*] \\[[^]]*] - (Job \\(\\d+\\) end with .*)");

    /**
     * The end of the log of the client, where it tells why the job ended
     */
    private static final int EXIT_REASON_LOG_BYTES = 256 * 1024;

    /**
     * The end of a job told by the client ({@code ClientJobProxy}): Job (id) end with state STATUS
     */
    private static final Pattern END_STATE = Pattern.compile("Job \\((\\d+)\\) end with state (\\w+)");

    private static final Pattern SUBMITTED_JOB = Pattern.compile("Submit job finished, job id: (\\d+)");

    /**
     * A row of {@code seatunnel.sh -l}: Job ID, Job Name, Job Status, Submit Time, ...
     */
    private static final Pattern JOB_ROW =
            Pattern.compile("^(\\d+)\\s+(.*?)\\s+(" + STATUSES + ")\\s+\\d{4}-\\d{2}-\\d{2} ");

    /**
     * The submit line is written in the first seconds of the client, the rest of the log is job metrics
     */
    private static final long MAX_SUBMIT_LOG_BYTES = 8L * 1024 * 1024;

    private static final long COMMAND_TIMEOUT_SECONDS = 60;

    private static final int MAX_ERROR_LINES = 5;

    private final TaskExecutionContext taskRequest;

    private final String seatunnelScript;

    private volatile String lastError;

    public SeatunnelJobClient(TaskExecutionContext taskRequest, String seatunnelScript) {
        this.taskRequest = taskRequest;
        this.seatunnelScript = seatunnelScript;
    }

    /**
     * @return the status of the job, {@link #NOT_FOUND} when the cluster does not know it, null when the cluster could
     * not be asked
     */
    public String jobStatus(long jobId) {
        return parseJobStatus(run("-j", String.valueOf(jobId)));
    }

    /**
     * @return the jobs of the cluster, null when the cluster could not be asked
     */
    public List<Job> jobs() {
        String output = run("-l");
        return output == null ? null : parseJobs(output);
    }

    public boolean cancel(long jobId) {
        return run("-can", String.valueOf(jobId)) != null;
    }

    /**
     * Stops the job with a savepoint, the client waits for the savepoint
     *
     * @return false when the client failed or did not end in time, see {@link #lastError()}
     */
    public boolean savepoint(long jobId, long timeoutSeconds) {
        return run(timeoutSeconds, "-s", String.valueOf(jobId)) != null;
    }

    /**
     * @return why the last command failed, null when it succeeded
     */
    public String lastError() {
        return lastError;
    }

    /**
     * @return the output of the client, null when it failed or timed out, see {@link #lastError()}
     */
    private String run(String... args) {
        return run(COMMAND_TIMEOUT_SECONDS, args);
    }

    private String run(long timeoutSeconds, String... args) {
        // a login shell, like the shell of the task: the profile may set the java of SeaTunnel
        SeatunnelEnvironment.Output output = SeatunnelEnvironment.run(taskRequest,
                seatunnelScript + " " + String.join(" ", args), true, timeoutSeconds);
        if (output.getExitCode() == 0) {
            lastError = null;
            return output.getText();
        }
        lastError = String.format("seatunnel.sh %s exited with %d%s", String.join(" ", args), output.getExitCode(),
                errorLines(output.getText()));
        return null;
    }

    /**
     * @return the error lines of the output of the client, at most {@link #MAX_ERROR_LINES}, else its last line
     */
    static String errorLines(String output) {
        List<String> lines = Arrays.stream(output.split("\n"))
                .map(String::trim)
                .filter(line -> line.contains(" ERROR ") || line.contains("Exception") || line.startsWith("Error"))
                .distinct()
                .limit(MAX_ERROR_LINES)
                .map(line -> line.length() > 300 ? line.substring(0, 300) + "..." : line)
                .collect(Collectors.toList());
        if (!lines.isEmpty()) {
            return ": " + String.join(" | ", lines);
        }
        String last = output.trim();
        last = last.substring(last.lastIndexOf('\n') + 1).trim();
        return last.isEmpty() ? "" : ": " + last;
    }

    /**
     * @return the id of the job the client of the task submitted, null when it did not submit one
     */
    public static Long submittedJobId(String logPath) {
        if (logPath == null || !Files.isRegularFile(Paths.get(logPath))) {
            return null;
        }
        long read = 0;
        try (BufferedReader reader = Files.newBufferedReader(Paths.get(logPath), StandardCharsets.UTF_8)) {
            String line;
            while ((line = reader.readLine()) != null && read < MAX_SUBMIT_LOG_BYTES) {
                read += line.length() + 1;
                Long jobId = parseSubmittedJobId(line);
                if (jobId != null) {
                    return jobId;
                }
            }
        } catch (IOException e) {
            log.warn("Read the task log {} failed: {}", logPath, e.getMessage());
        }
        return null;
    }

    /**
     * @return why the client of the task said the job ended, e.g. it lost the connection to the master, null when
     * its log does not tell
     */
    public static String clientExitReason(String logPath) {
        if (logPath == null || !Files.isRegularFile(Paths.get(logPath))) {
            return null;
        }
        try (RandomAccessFile file = new RandomAccessFile(logPath, "r")) {
            long start = Math.max(0, file.length() - EXIT_REASON_LOG_BYTES);
            byte[] tail = new byte[(int) (file.length() - start)];
            file.seek(start);
            file.readFully(tail);
            return parseClientExitReason(new String(tail, StandardCharsets.UTF_8));
        } catch (IOException e) {
            return null;
        }
    }

    static String parseClientExitReason(String log) {
        String reason = null;
        for (String line : log.split("\n")) {
            Matcher matcher = CLIENT_EXIT_REASON.matcher(line);
            if (matcher.find()) {
                reason = matcher.group(1).trim();
            }
        }
        return reason == null || reason.length() <= 300 ? reason : reason.substring(0, 300) + "...";
    }

    /**
     * @param reason why the client said the job ended, see {@link #clientExitReason(String)}
     * @return the status the job ended with, null when the reason does not tell it for the job
     */
    public static String parseEndState(String reason, long jobId) {
        if (reason == null) {
            return null;
        }
        Matcher matcher = END_STATE.matcher(reason);
        return matcher.find() && matcher.group(1).equals(String.valueOf(jobId)) ? matcher.group(2) : null;
    }

    public static Long parseSubmittedJobId(String text) {
        Matcher matcher = SUBMITTED_JOB.matcher(text);
        return matcher.find() ? Long.valueOf(matcher.group(1)) : null;
    }

    /**
     * @param output the output of {@code seatunnel.sh -j}: the client log, then one line of JSON
     */
    public static String parseJobStatus(String output) {
        if (output == null) {
            return null;
        }
        for (String line : output.split("\n")) {
            String json = line.trim();
            if (!json.startsWith("{\"jobId\"") && !json.startsWith("{\"err\"")) {
                continue;
            }
            ObjectNode node = JSONUtils.parseObject(json);
            if (node == null) {
                continue;
            }
            JsonNode status = node.get("jobStatus");
            if (status != null && status.isTextual()) {
                return status.asText();
            }
            JsonNode err = node.get("err");
            if (err != null && err.asText().contains("not found")) {
                return NOT_FOUND;
            }
        }
        return null;
    }

    /**
     * @param output the output of {@code seatunnel.sh -l}: the client log, then a table of the jobs
     */
    public static List<Job> parseJobs(String output) {
        if (output == null) {
            return Collections.emptyList();
        }
        return Arrays.stream(output.split("\n"))
                .map(JOB_ROW::matcher)
                .filter(Matcher::find)
                .map(m -> new Job(Long.parseLong(m.group(1)), m.group(2).trim(), m.group(3)))
                .collect(Collectors.toList());
    }

    public static boolean isEnded(String status) {
        return ENDED_STATUSES.contains(status);
    }

    public static final class Job {

        private final long id;
        private final String name;
        private final String status;

        public Job(long id, String name, String status) {
            this.id = id;
            this.name = name;
            this.status = status;
        }

        public long getId() {
            return id;
        }

        public String getName() {
            return name;
        }

        public String getStatus() {
            return status;
        }
    }
}
