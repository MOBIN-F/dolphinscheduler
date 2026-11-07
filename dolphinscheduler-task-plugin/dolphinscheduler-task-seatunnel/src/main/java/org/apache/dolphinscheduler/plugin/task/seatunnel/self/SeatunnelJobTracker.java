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

import static org.apache.dolphinscheduler.plugin.task.api.TaskConstants.EXIT_CODE_FAILURE;
import static org.apache.dolphinscheduler.plugin.task.api.TaskConstants.EXIT_CODE_KILL;
import static org.apache.dolphinscheduler.plugin.task.api.TaskConstants.EXIT_CODE_SUCCESS;

import java.io.IOException;
import java.text.ParseException;
import java.text.SimpleDateFormat;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

import lombok.extern.slf4j.Slf4j;

/**
 * Takes over a job of the cluster whose client exited, e.g. when the master of the cluster switched: writes the job
 * progress to the task log like the client did, until the job ends.
 */
@Slf4j
public class SeatunnelJobTracker {

    private static final String STARS = "***********************************************";

    private static final String TRACKED = "（由 DolphinScheduler 跟踪）";

    private static final String TIME_FORMAT = "yyyy-MM-dd HH:mm:ss";

    private final SeatunnelRestClient restClient;

    private final SeatunnelJobClient jobClient;

    private final BooleanSupplier cancelled;

    private long pollIntervalMillis;

    private long queryRetryIntervalMillis = TimeUnit.SECONDS.toMillis(10);

    /**
     * How long the cluster may not answer, e.g. while a new master takes over
     */
    private long queryRetryTimeoutMillis = TimeUnit.MINUTES.toMillis(5);

    private long progressIntervalMillis;

    /**
     * The last reason the cluster could not be asked, logged once, and how many times it happened since
     */
    private String lastFailure;

    private int failures;

    /**
     * The last reason the REST API failed while seatunnel.sh answered, logged once
     */
    private String lastRestFailure;

    /**
     * The status the tracked job ended with, null when it did not end while it was tracked
     */
    private volatile String endStatus;

    public SeatunnelJobTracker(SeatunnelRestClient restClient, SeatunnelJobClient jobClient,
                               BooleanSupplier cancelled) {
        this.restClient = restClient;
        this.jobClient = jobClient;
        this.cancelled = cancelled;
        // a query without the REST API starts a client JVM
        this.pollIntervalMillis = TimeUnit.SECONDS.toMillis(restClient.isAvailable() ? 10 : 30);
        this.progressIntervalMillis = TimeUnit.SECONDS.toMillis(restClient.getMetricsIntervalSeconds());
    }

    /**
     * @param clientExitCode the exit code of the client
     * @param clientReason   why the client exited, from its log, null when it is not known
     * @return the exit code of the task
     */
    public int track(long jobId, int clientExitCode, String clientReason) throws InterruptedException {
        endStatus = null;
        SeatunnelRestClient.JobInfo info = query(jobId);
        if (info == null) {
            log.error("SeaTunnel 客户端异常退出，且连续 {} 分钟无法从集群查到作业 {} 的状态，任务按失败处理。作业可能仍在集群中运行，"
                    + "请在集群中确认", TimeUnit.MILLISECONDS.toMinutes(queryRetryTimeoutMillis), jobId);
            return clientExitCode;
        }
        if (SeatunnelJobClient.NOT_FOUND.equals(info.getStatus())) {
            log.warn("SeaTunnel 客户端异常退出，集群中查不到作业 {}，任务按失败处理", jobId);
            return clientExitCode;
        }
        if (SeatunnelJobClient.isEnded(info.getStatus())) {
            log.info("SeaTunnel 集群中作业 {} 的状态为 {}", jobId, info.getStatus());
            logSummary(info);
            return ended(info.getStatus(), clientExitCode);
        }
        log.warn("SeaTunnel 客户端已退出{}，但集群中作业 {} 仍在运行（状态 {}），可能发生了 master 切换。"
                + "已由 DolphinScheduler 接管，每 {}s 输出一次作业进度，作业结束后按结果设置任务状态",
                clientReason == null ? "" : "（原因：" + clientReason + "）", jobId, info.getStatus(),
                TimeUnit.MILLISECONDS.toSeconds(Math.max(progressIntervalMillis, pollIntervalMillis)));
        if (!restClient.isAvailable()) {
            log.warn("未找到 SeaTunnel 集群的 REST 地址（seatunnel.yaml 的 http.enable-http），只能通过 seatunnel.sh 查询状态，"
                    + "不能输出读写条数");
        }

        SeatunnelRestClient.JobInfo progress = info;
        long progressAt = System.currentTimeMillis();
        String status = info.getStatus();
        while (!cancelled.getAsBoolean()) {
            sleep(pollIntervalMillis);
            if (cancelled.getAsBoolean()) {
                break;
            }
            SeatunnelRestClient.JobInfo current = query(jobId);
            if (current == null) {
                log.error("连续 {} 分钟无法从 SeaTunnel 集群查到作业 {} 的状态，停止跟踪，任务按失败处理。作业可能仍在集群中运行，"
                        + "请在集群中确认", TimeUnit.MILLISECONDS.toMinutes(queryRetryTimeoutMillis), jobId);
                return EXIT_CODE_FAILURE;
            }
            if (SeatunnelJobClient.NOT_FOUND.equals(current.getStatus())) {
                log.error("SeaTunnel 集群中已找不到作业 {}，任务按失败处理", jobId);
                return EXIT_CODE_FAILURE;
            }
            if (!current.getStatus().equals(status)) {
                log.info("SeaTunnel 集群中作业 {} 的状态：{} -> {}", jobId, status, current.getStatus());
                status = current.getStatus();
            }
            if (SeatunnelJobClient.isEnded(current.getStatus())) {
                logSummary(current);
                return ended(current.getStatus(), EXIT_CODE_FAILURE);
            }
            long now = System.currentTimeMillis();
            if (now - progressAt >= progressIntervalMillis) {
                if (current.hasCounts()) {
                    logProgress(progress, progressAt, current, now);
                    progress = current;
                } else {
                    log.info("SeaTunnel 集群中作业 {} 的状态为 {}", jobId, current.getStatus());
                }
                progressAt = now;
            }
        }
        return EXIT_CODE_KILL;
    }

    /**
     * @return the exit code of the task for a job that ended: a job stopped with a savepoint is stopped
     */
    private int ended(String status, int failureExitCode) {
        endStatus = status;
        if ("FINISHED".equals(status)) {
            return EXIT_CODE_SUCCESS;
        }
        return SeatunnelJobClient.SAVEPOINT_DONE.equals(status) ? EXIT_CODE_KILL : failureExitCode;
    }

    /**
     * @return the status the job ended with while it was tracked, null when it did not end
     */
    public String getEndStatus() {
        return endStatus;
    }

    /**
     * @return the job, null when the cluster did not answer in time
     */
    SeatunnelRestClient.JobInfo query(long jobId) throws InterruptedException {
        long deadline = System.currentTimeMillis() + queryRetryTimeoutMillis;
        while (true) {
            List<String> reasons = new ArrayList<>();
            SeatunnelRestClient.JobInfo info = queryOnce(jobId, reasons);
            if (info != null) {
                if (lastFailure != null) {
                    log.info("已恢复从 SeaTunnel 集群查询作业 {} 的状态（期间失败 {} 次）", jobId, failures);
                    lastFailure = null;
                    failures = 0;
                }
                return info;
            }
            String reason = String.join("；", reasons);
            failures++;
            if (!reason.equals(lastFailure)) {
                log.warn("查询 SeaTunnel 作业 {} 的状态失败，{}s 后重试：{}", jobId,
                        TimeUnit.MILLISECONDS.toSeconds(queryRetryIntervalMillis), reason);
                lastFailure = reason;
            }
            if (cancelled.getAsBoolean() || System.currentTimeMillis() >= deadline) {
                return null;
            }
            sleep(queryRetryIntervalMillis);
        }
    }

    private SeatunnelRestClient.JobInfo queryOnce(long jobId, List<String> reasons) {
        SeatunnelRestClient.JobInfo info = queryCluster(jobId, reasons);
        if (info != null && SeatunnelJobClient.UNKNOWABLE.equals(info.getStatus())) {
            // a new master restores the job after a master switch, it tells the status after
            reasons.add("集群返回的作业状态为 UNKNOWABLE，新的 master 可能还在恢复作业");
            return null;
        }
        return info;
    }

    private SeatunnelRestClient.JobInfo queryCluster(long jobId, List<String> reasons) {
        String restError = null;
        if (restClient.isAvailable()) {
            try {
                SeatunnelRestClient.JobInfo info = restClient.jobInfo(jobId);
                if (lastRestFailure != null) {
                    log.info("已恢复通过 REST 查询 SeaTunnel 作业 {}，继续输出读写条数", jobId);
                    lastRestFailure = null;
                }
                return info;
            } catch (IOException e) {
                restError = "REST " + e.getMessage();
                reasons.add(restError);
            }
        }
        String status = jobClient.jobStatus(jobId);
        if (status != null) {
            if (restError != null && !restError.equals(lastRestFailure)) {
                log.warn("通过 REST 查询 SeaTunnel 作业 {} 失败，改用 seatunnel.sh 查询，只能输出状态、不能输出读写条数：{}", jobId,
                        restError);
                lastRestFailure = restError;
            }
            return new SeatunnelRestClient.JobInfo(jobId, status, null, null, null, -1, -1, -1);
        }
        reasons.add(jobClient.lastError());
        return null;
    }

    /**
     * The job progress of the client ({@code JobMetricsRunner})
     */
    private void logProgress(SeatunnelRestClient.JobInfo last, long lastAt, SeatunnelRestClient.JobInfo current,
                             long now) {
        long seconds = Math.max(1, (now - lastAt) / 1000);
        boolean lastCounts = last.hasCounts();
        String commitRate = current.getWriteCount() > 0
                ? String.format("%.2f%%", current.getCommittedCount() * 100.0 / current.getWriteCount())
                : "N/A";
        List<String> lines = new ArrayList<>();
        lines.add(STARS);
        lines.add("           Job Progress Information" + TRACKED);
        lines.add(STARS);
        lines.add(row("Job Id", current.getJobId()));
        lines.add(row("Read Count So Far", current.getReadCount()));
        lines.add(row("Write Attempt Count So Far", current.getWriteCount()));
        lines.add(row("Write Committed Count So Far", current.getCommittedCount()));
        lines.add(row("Commit Rate", commitRate));
        lines.add(row("Average Read Count",
                (lastCounts ? (current.getReadCount() - last.getReadCount()) / seconds : 0) + "/s"));
        lines.add(row("Average Write Attempt Count",
                (lastCounts ? (current.getWriteCount() - last.getWriteCount()) / seconds : 0) + "/s"));
        lines.add(row("Average Write Committed Count",
                (lastCounts ? (current.getCommittedCount() - last.getCommittedCount()) / seconds : 0) + "/s"));
        lines.add(row("Last Statistic Time", format(lastAt)));
        lines.add(row("Current Statistic Time", format(now)));
        lines.add(STARS);
        lines.forEach(line -> log.info("{}", line));
    }

    /**
     * The job statistic of the client at the end of a job ({@code ClientExecuteCommand})
     */
    private void logSummary(SeatunnelRestClient.JobInfo info) {
        if ("FAILED".equals(info.getStatus()) && info.getErrorMessage() != null) {
            log.error("SeaTunnel 作业 {} 失败：{}", info.getJobId(), info.getErrorMessage());
        }
        if (!info.hasCounts()) {
            return;
        }
        List<String> lines = new ArrayList<>();
        lines.add(STARS);
        lines.add("           Job Statistic Information" + TRACKED);
        lines.add(STARS);
        lines.add(row("Start Time", info.getStartTime()));
        lines.add(row("End Time", info.getFinishTime()));
        lines.add(row("Total Time(s)", seconds(info.getStartTime(), info.getFinishTime())));
        lines.add(row("Total Read Count", info.getReadCount()));
        lines.add(row("Total Write Count", info.getWriteCount()));
        lines.add(row("Total Failed Count", Math.max(0, info.getReadCount() - info.getWriteCount())));
        lines.add(STARS);
        lines.forEach(line -> log.info("{}", line));
    }

    static String row(String name, Object value) {
        return String.format("%-26s: %19s", name, value == null ? "" : value);
    }

    private static String format(long millis) {
        return new SimpleDateFormat(TIME_FORMAT).format(new Date(millis));
    }

    private static String seconds(String start, String end) {
        if (start == null || end == null) {
            return "";
        }
        try {
            SimpleDateFormat format = new SimpleDateFormat(TIME_FORMAT);
            return String.valueOf((format.parse(end).getTime() - format.parse(start).getTime()) / 1000);
        } catch (ParseException e) {
            return "";
        }
    }

    private void sleep(long millis) throws InterruptedException {
        long until = System.currentTimeMillis() + millis;
        while (!cancelled.getAsBoolean() && System.currentTimeMillis() < until) {
            Thread.sleep(Math.min(1000L, Math.max(1L, until - System.currentTimeMillis())));
        }
    }

    void setIntervals(long pollIntervalMillis, long progressIntervalMillis, long queryRetryIntervalMillis,
                      long queryRetryTimeoutMillis) {
        this.pollIntervalMillis = pollIntervalMillis;
        this.progressIntervalMillis = progressIntervalMillis;
        this.queryRetryIntervalMillis = queryRetryIntervalMillis;
        this.queryRetryTimeoutMillis = queryRetryTimeoutMillis;
    }
}
