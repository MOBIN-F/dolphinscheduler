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

import static org.apache.dolphinscheduler.plugin.task.api.TaskConstants.EXIT_CODE_KILL;
import static org.apache.dolphinscheduler.plugin.task.api.TaskConstants.EXIT_CODE_SUCCESS;

import org.apache.dolphinscheduler.common.utils.JSONUtils;
import org.apache.dolphinscheduler.plugin.task.api.TaskCallBack;
import org.apache.dolphinscheduler.plugin.task.api.TaskException;
import org.apache.dolphinscheduler.plugin.task.api.TaskExecutionContext;
import org.apache.dolphinscheduler.plugin.task.api.model.Property;
import org.apache.dolphinscheduler.plugin.task.api.stream.StreamTask;
import org.apache.dolphinscheduler.plugin.task.api.utils.LogUtils;
import org.apache.dolphinscheduler.plugin.task.seatunnel.Constants;
import org.apache.dolphinscheduler.plugin.task.seatunnel.DeployModeEnum;
import org.apache.dolphinscheduler.plugin.task.seatunnel.SeatunnelTask;

import org.apache.commons.lang3.BooleanUtils;
import org.apache.commons.lang3.StringUtils;

import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import lombok.extern.slf4j.Slf4j;

import org.slf4j.MDC;

/**
 * A SeaTunnel Zeta task. A job of the cluster stopped with a savepoint (by {@link #savePoint()}, by the stop of the
 * task when {@code stopWithSavepoint} is on, or in the cluster) ends the task as stopped and is saved as the app link
 * of the task instance. A run that checks "restore from savepoint" gets it from master and restores the job
 * ({@code -r <job id>}), else the job starts as configured.
 */
@Slf4j
public class SeatunnelEngineTask extends SeatunnelTask implements StreamTask {

    /**
     * The prepared parameter master sets to the last savepoint of the task when the run checked "restore from
     * savepoint"
     */
    public static final String RESTORE_JOB_ID_PARAM = "seatunnel.restore.job_id";

    /**
     * The prepared parameter master sets to the last savepoint of the task when the run did not check "restore from
     * savepoint", for the log
     */
    public static final String AVAILABLE_JOB_ID_PARAM = "seatunnel.restore.available_job_id";

    /**
     * The prepared parameter master sets when the run checked "restore from savepoint" but the task has no savepoint
     */
    public static final String RESTORE_MISSING_PARAM = "seatunnel.restore.missing";

    private static final String RESTORE_HINT = "运行或重跑工作流时勾选“从 savepoint 恢复”即可从该 savepoint 恢复";

    /**
     * The app link of a task instance whose job was stopped with a savepoint, followed by the job id
     */
    public static final String SAVEPOINT_APP_LINK = "seatunnel-savepoint:";

    /**
     * The app link of a task instance whose job ended otherwise, followed by the job id
     */
    public static final String JOB_APP_LINK = "seatunnel-job:";

    /**
     * The exit code of a SeaTunnel client whose job failed, or that lost the job
     */
    private static final int CLIENT_FAILURE = 1;

    private static final long DEFAULT_SAVEPOINT_TIMEOUT_MINUTES = 10;

    private static final Pattern RESTORE_OPTION = Pattern.compile("(?:^|\\s)(?:-r|--restore)(?:\\s|=)");

    private static final Pattern CONFIG_JOB_NAME =
            Pattern.compile("(?m)(?:^|[{,])\\s*\"?job\\.name\"?\\s*[=:]\\s*(?:\"([^\"]*)\"|([^\\s,#}\"]+))");

    private static final Pattern OPTION_JOB_NAME =
            Pattern.compile("(?:^|\\s)(?:-n|--name)(?:\\s+|=)(?:'([^']*)'|\"([^\"]*)\"|(\\S+))");

    private SeatunnelEngineParameters seatunnelParameters;

    private SeatunnelJobClient jobClient;

    private SeatunnelRestClient restClient;

    private SeatunnelJobTracker tracker;

    /**
     * The name of the job in the cluster, null when it is not known
     */
    private String jobName;

    /**
     * The job that is tracked after its client exited
     */
    private volatile Long trackedJobId;

    private volatile boolean cancelled;

    /**
     * The job of the last savepoint of the task, restored by this run; null when the job starts as configured
     */
    private Long restoreJobId;

    private final AtomicBoolean savepointing = new AtomicBoolean();

    /**
     * Whether a savepoint that fails falls back to a cancel of the job: the task was stopped
     */
    private volatile boolean cancelIfSavepointFails;

    /**
     * The status the job ended with after the last savepoint, null when it did not end
     */
    private volatile String savepointStatus;

    private long savepointPollMillis = TimeUnit.SECONDS.toMillis(5);

    /**
     * How long the client may run after the savepoint, it exits by itself
     */
    private long clientExitGraceMillis = TimeUnit.SECONDS.toMillis(60);

    private Long savepointTimeoutMillis;

    public SeatunnelEngineTask(TaskExecutionContext taskExecutionContext) {
        super(taskExecutionContext);
    }

    @Override
    public void init() {
        seatunnelParameters =
                JSONUtils.parseObject(taskRequest.getTaskParams(), SeatunnelEngineParameters.class);
        setSeatunnelParameters(seatunnelParameters);
        super.init();
        jobClient = new SeatunnelJobClient(taskRequest, SEATUNNEL_BIN_DIR + seatunnelParameters.getStartupScript());
        restoreJobId = restoreJobId(taskRequest.getPrepareParamsMap());
    }

    /**
     * @return the job to restore that master set, null when there is none
     */
    static Long restoreJobId(Map<String, Property> params) {
        Property available = params == null ? null : params.get(AVAILABLE_JOB_ID_PARAM);
        if (available != null && StringUtils.isNotBlank(available.getValue())) {
            log.info("该任务有 savepoint（job id {}），本次没有勾选“从 savepoint 恢复”，作业按任务配置启动",
                    available.getValue());
        }
        Property missing = params == null ? null : params.get(RESTORE_MISSING_PARAM);
        if (missing != null && Boolean.parseBoolean(missing.getValue())) {
            log.info("本次勾选了“从 savepoint 恢复”，但该任务没有可用的 savepoint，作业按任务配置启动");
        }
        Property restore = params == null ? null : params.get(RESTORE_JOB_ID_PARAM);
        if (restore == null || !StringUtils.isNumeric(restore.getValue())) {
            return null;
        }
        try {
            return Long.valueOf(restore.getValue());
        } catch (NumberFormatException e) {
            return null;
        }
    }

    @Override
    public List<String> buildOptions() throws Exception {
        List<String> args = super.buildOptions();
        if (!Objects.isNull(seatunnelParameters.getDeployMode())) {
            args.add(Constants.DEPLOY_MODE_OPTIONS);
            args.add(seatunnelParameters.getDeployMode().getCommand());
        }
        jobName = jobName(configContent, seatunnelParameters.getOthers());
        if (jobName == null && isClusterMode() && StringUtils.isNotBlank(taskRequest.getTaskName())) {
            // name the job after the task, so that the cluster shows it and a second run of it is recognized
            jobName = taskRequest.getTaskName();
            args.add(Constants.JOB_NAME_OPTIONS);
            args.add(quoteForBash(jobName));
        }
        if (restoreJobId != null) {
            if (!isClusterMode()) {
                log.warn("作业 {} 保存了 savepoint，但 {} 模式不支持恢复，作业按任务配置启动", restoreJobId,
                        seatunnelParameters.getDeployMode());
                restoreJobId = null;
            } else if (seatunnelParameters.getOthers() != null
                    && RESTORE_OPTION.matcher(seatunnelParameters.getOthers()).find()) {
                log.info("其他参数中已指定 -r，不使用该任务保存的 savepoint（job id {}）", restoreJobId);
                restoreJobId = null;
            } else {
                log.info("本次勾选了“从 savepoint 恢复”：从作业 {} 保存的 savepoint 恢复（-r {}）", restoreJobId,
                        restoreJobId);
                args.add(Constants.RESTORE_OPTIONS);
                args.add(String.valueOf(restoreJobId));
            }
        }
        if (StringUtils.isNotBlank(seatunnelParameters.getOthers())) {
            args.add(seatunnelParameters.getOthers());
        }
        return args;
    }

    /**
     * Refuses to submit the job when the cluster still runs a job of the same name, e.g. the job of a run that
     * failed in DolphinScheduler while the job kept running.
     */
    @Override
    protected void beforeSubmit() {
        if (!isClusterMode() || jobName == null || SeatunnelJobClient.DEFAULT_JOB_NAME.equals(jobName)) {
            return;
        }
        List<SeatunnelJobClient.Job> jobs = runningJobs();
        if (jobs == null) {
            log.warn("无法查询 SeaTunnel 集群的作业列表，跳过同名作业检查，继续提交作业 {}", jobName);
            return;
        }
        Optional<SeatunnelJobClient.Job> running = jobs.stream()
                .filter(job -> jobName.equals(job.getName()) && !SeatunnelJobClient.isEnded(job.getStatus()))
                .findFirst();
        if (running.isPresent()) {
            String message = String.format(
                    "SeaTunnel 集群中已有同名作业 %s（job id: %d）处于 %s 状态，为避免重复运行，本次不提交。"
                            + "如需重新运行，请先停止原作业：seatunnel.sh -can %d",
                    jobName, running.get().getId(), running.get().getStatus(), running.get().getId());
            log.error(message);
            throw new TaskException(message);
        }
    }

    /**
     * @return the jobs of the cluster, from its REST API, else from seatunnel.sh; null when neither answered
     */
    private List<SeatunnelJobClient.Job> runningJobs() {
        SeatunnelRestClient rest = restClient();
        if (rest.isAvailable()) {
            try {
                return rest.runningJobs();
            } catch (IOException e) {
                log.warn("通过 REST 查询 SeaTunnel 作业列表失败，改用 seatunnel.sh -l：{}", e.getMessage());
            }
        }
        List<SeatunnelJobClient.Job> jobs = jobClient.jobs();
        if (jobs == null) {
            log.warn("seatunnel.sh -l 失败：{}", jobClient.lastError());
        }
        return jobs;
    }

    /**
     * The client exits with 1 when it is told the job failed or it lost the job, which also happens when the master
     * of the cluster switches while the job goes on: the job is then taken over, the result of the task is the end
     * of the job in the cluster.
     */
    @Override
    protected int afterClientExit(int exitStatusCode) throws InterruptedException {
        if (!isClusterMode()) {
            return exitStatusCode;
        }
        Long jobId = SeatunnelJobClient.submittedJobId(taskRequest.getLogPath());
        if (jobId == null) {
            // the job was not submitted: a savepoint to restore is kept for the next run
            return exitStatusCode;
        }
        trackedJobId = jobId;
        String reason = SeatunnelJobClient.clientExitReason(taskRequest.getLogPath());
        int exitCode = exitStatusCode;
        String endStatus = SeatunnelJobClient.parseEndState(reason, jobId);
        if (exitStatusCode == CLIENT_FAILURE) {
            if (cancelled) {
                cancelJob(jobId);
                exitCode = EXIT_CODE_KILL;
            } else {
                exitCode = tracker().track(jobId, exitStatusCode, reason);
                endStatus = tracker().getEndStatus();
            }
        } else if (endStatus == null) {
            // the client was killed after the savepoint
            endStatus = savepointStatus;
        }
        if (SeatunnelJobClient.SAVEPOINT_DONE.equals(endStatus)) {
            log.info("SeaTunnel 作业 {} 已保存 savepoint 并停止，任务状态设为停止。{}", jobId, RESTORE_HINT);
            reportRuntimeContext(SAVEPOINT_APP_LINK + jobId);
            return EXIT_CODE_KILL;
        }
        if (restoreJobId != null && exitCode != EXIT_CODE_SUCCESS) {
            log.warn("从 savepoint 恢复的作业 {} 没有正常结束，该 savepoint 不能再用于恢复", jobId);
        }
        reportRuntimeContext(JOB_APP_LINK + jobId);
        return exitCode;
    }

    @Override
    public void cancelApplication() throws TaskException {
        if (!cancelled && isClusterMode() && BooleanUtils.isTrue(seatunnelParameters.getStopWithSavepoint())) {
            Long jobId = jobId();
            if (jobId == null) {
                log.info("作业还未提交到 SeaTunnel 集群，不做 savepoint，直接停止任务");
            } else if (startSavepoint(jobId, true)) {
                log.info("停止任务：先对 SeaTunnel 作业 {} 做 savepoint，完成后作业和任务自动停止", jobId);
                return;
            } else {
                log.info("SeaTunnel 作业 {} 的 savepoint 正在进行，完成后任务自动停止", jobId);
                return;
            }
        }
        cancelled = true;
        Long jobId = trackedJobId;
        if (jobId != null) {
            cancelJob(jobId);
        }
        super.cancelApplication();
    }

    /**
     * Stops the job of the cluster with a savepoint, the task then ends as stopped. It returns once the savepoint is
     * triggered: the savepoint goes on in the background, the task log tells its result.
     */
    @Override
    public void savePoint() throws TaskException {
        if (!isClusterMode()) {
            throw new TaskException("只有 cluster 模式的 SeaTunnel 作业支持 savepoint");
        }
        if (cancelled) {
            throw new TaskException("任务正在停止");
        }
        Long jobId = jobId();
        if (jobId == null) {
            throw new TaskException("作业还未提交到 SeaTunnel 集群，请稍后再试");
        }
        if (!startSavepoint(jobId, false)) {
            throw new TaskException("SeaTunnel 作业 " + jobId + " 的 savepoint 正在进行");
        }
        log.info("收到 savepoint 请求：对 SeaTunnel 作业 {} 做 savepoint 并停止作业", jobId);
    }

    /**
     * @return the job of the cluster of this run, null when it is not submitted yet
     */
    private Long jobId() {
        Long jobId = trackedJobId;
        return jobId != null ? jobId : SeatunnelJobClient.submittedJobId(taskRequest.getLogPath());
    }

    /**
     * @param cancelOnFailure whether the job is cancelled when the savepoint fails: the task was stopped
     * @return false when a savepoint already goes on, it then also cancels on failure if asked
     */
    private boolean startSavepoint(long jobId, boolean cancelOnFailure) {
        if (cancelOnFailure) {
            cancelIfSavepointFails = true;
        }
        if (!savepointing.compareAndSet(false, true)) {
            return false;
        }
        savepointStatus = null;
        Map<String, String> mdc = MDC.getCopyOfContextMap();
        Thread thread = new Thread(() -> {
            if (mdc != null) {
                MDC.setContextMap(mdc);
            }
            LogUtils.setTaskInstanceLogFullPathMDC(taskRequest.getLogPath());
            try {
                savepoint(jobId);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } catch (Exception e) {
                log.error("SeaTunnel 作业 {} 的 savepoint 出错", jobId, e);
            } finally {
                savepointing.set(false);
                MDC.clear();
            }
        }, "seatunnel-savepoint-" + jobId);
        thread.setDaemon(true);
        thread.start();
        return true;
    }

    /**
     * Stops the job with a savepoint and waits for it to end
     */
    void savepoint(long jobId) throws InterruptedException {
        long timeoutMillis = savepointTimeoutMillis();
        long deadline = System.currentTimeMillis() + timeoutMillis;
        log.info("开始对 SeaTunnel 作业 {} 做 savepoint 并停止作业，最长等待 {} 分钟（环境变量 {}）", jobId,
                TimeUnit.MILLISECONDS.toMinutes(timeoutMillis), ENV_SAVEPOINT_TIMEOUT_MINUTES);
        String failure = triggerSavepoint(jobId, timeoutMillis);
        String status = jobStatus(jobId);
        if (failure != null && !"DOING_SAVEPOINT".equals(status) && !SeatunnelJobClient.SAVEPOINT_DONE.equals(status)) {
            savepointFailed(jobId, failure);
            return;
        }
        while (!cancelled && !isEnded(status) && System.currentTimeMillis() < deadline) {
            Thread.sleep(savepointPollMillis);
            status = jobStatus(jobId);
        }
        if (cancelled) {
            return;
        }
        if (SeatunnelJobClient.SAVEPOINT_DONE.equals(status)) {
            savepointStatus = status;
            log.info("SeaTunnel 作业 {} 的 savepoint 已完成", jobId);
            waitForClientExit();
            return;
        }
        if (isEnded(status)) {
            savepointStatus = status;
            log.warn("SeaTunnel 作业 {} 已结束（{}），没有保存 savepoint", jobId, status);
            return;
        }
        savepointFailed(jobId, status == null ? "查询不到作业状态"
                : String.format("%d 分钟内没有完成，作业状态 %s", TimeUnit.MILLISECONDS.toMinutes(timeoutMillis), status));
    }

    /**
     * @return why the cluster did not take the savepoint, null when it took it
     */
    private String triggerSavepoint(long jobId, long timeoutMillis) {
        SeatunnelRestClient rest = restClient();
        String restError = null;
        if (rest.isAvailable()) {
            try {
                if (!rest.stopJobWithSavepoint(jobId, (int) Math.min(timeoutMillis, Integer.MAX_VALUE))) {
                    log.info("SeaTunnel 集群在等待时间内没有返回 savepoint 的结果，继续查询作业状态");
                }
                return null;
            } catch (IOException e) {
                restError = "REST " + e.getMessage();
                log.warn("通过 REST 对 SeaTunnel 作业 {} 做 savepoint 失败，改用 seatunnel.sh -s：{}", jobId,
                        e.getMessage());
            }
        }
        if (jobClient.savepoint(jobId, TimeUnit.MILLISECONDS.toSeconds(timeoutMillis))) {
            return null;
        }
        String error = "seatunnel.sh -s 失败：" + jobClient.lastError();
        return restError == null ? error : restError + "；" + error;
    }

    private void savepointFailed(long jobId, String reason) {
        if (!cancelIfSavepointFails) {
            log.error("SeaTunnel 作业 {} 的 savepoint 失败（{}），作业继续运行", jobId, reason);
            return;
        }
        log.error("SeaTunnel 作业 {} 的 savepoint 失败（{}），改为直接取消作业并停止任务，没有保存 savepoint", jobId, reason);
        cancelled = true;
        cancelJob(jobId);
        super.cancelApplication();
    }

    /**
     * The client exits by itself once the job ended, else it is killed
     */
    private void waitForClientExit() throws InterruptedException {
        long until = System.currentTimeMillis() + clientExitGraceMillis;
        while (isClientRunning() && System.currentTimeMillis() < until) {
            Thread.sleep(Math.min(500L, savepointPollMillis));
        }
        if (isClientRunning()) {
            log.warn("作业已停止，但 SeaTunnel 客户端 {}s 内没有退出，停止客户端",
                    TimeUnit.MILLISECONDS.toSeconds(clientExitGraceMillis));
            super.cancelApplication();
        }
    }

    /**
     * @return the status of the job, null when the cluster did not answer
     */
    private String jobStatus(long jobId) {
        SeatunnelRestClient rest = restClient();
        if (rest.isAvailable()) {
            try {
                return rest.jobInfo(jobId).getStatus();
            } catch (IOException e) {
                log.debug("Query the job {} with REST failed: {}", jobId, e.getMessage());
            }
        }
        return jobClient.jobStatus(jobId);
    }

    private static boolean isEnded(String status) {
        return SeatunnelJobClient.isEnded(status) || SeatunnelJobClient.NOT_FOUND.equals(status);
    }

    private long savepointTimeoutMillis() {
        if (savepointTimeoutMillis != null) {
            return savepointTimeoutMillis;
        }
        String minutes = environment().get(ENV_SAVEPOINT_TIMEOUT_MINUTES);
        long value = DEFAULT_SAVEPOINT_TIMEOUT_MINUTES;
        if (StringUtils.isNumeric(StringUtils.trim(minutes)) && Long.parseLong(minutes.trim()) > 0) {
            value = Long.parseLong(minutes.trim());
        }
        return TimeUnit.MINUTES.toMillis(value);
    }

    private void cancelJob(long jobId) {
        log.info("取消 SeaTunnel 集群中的作业 {}", jobId);
        SeatunnelRestClient rest = restClient();
        if (rest.isAvailable()) {
            try {
                rest.stopJob(jobId);
                return;
            } catch (IOException e) {
                log.warn("通过 REST 取消 SeaTunnel 作业 {} 失败，改用 seatunnel.sh -can：{}", jobId, e.getMessage());
            }
        }
        if (!jobClient.cancel(jobId)) {
            log.error("取消 SeaTunnel 作业 {} 失败，请在集群中手动停止：seatunnel.sh -can {}（{}）", jobId, jobId,
                    jobClient.lastError());
        }
    }

    private SeatunnelJobTracker tracker() {
        if (tracker == null) {
            tracker = new SeatunnelJobTracker(restClient(), jobClient, () -> cancelled);
        }
        return tracker;
    }

    /**
     * @return the REST API of the cluster, from the config of SEATUNNEL_HOME or SEATUNNEL_REST_URLS
     */
    private SeatunnelRestClient restClient() {
        if (restClient == null) {
            Map<String, String> env = environment();
            restClient = SeatunnelRestClient.of(env.get(ENV_SEATUNNEL_HOME), env.get(ENV_REST_URLS));
            if (restClient.isAvailable()) {
                log.info("SeaTunnel 集群的 REST 地址：{}", String.join(", ", restClient.getBaseUrls()));
            }
        }
        return restClient;
    }

    private boolean isClusterMode() {
        DeployModeEnum deployMode = seatunnelParameters.getDeployMode();
        // cluster is the default mode of seatunnel.sh
        return deployMode == null || deployMode == DeployModeEnum.cluster;
    }

    /**
     * @return the -n of the other options, else the job.name of the config (-n wins over job.name), else null
     */
    static String jobName(String config, String others) {
        if (others != null) {
            Matcher matcher = OPTION_JOB_NAME.matcher(others);
            if (matcher.find()) {
                return firstNonNull(matcher.group(1), firstNonNull(matcher.group(2), matcher.group(3)));
            }
        }
        if (config != null) {
            Matcher matcher = CONFIG_JOB_NAME.matcher(config);
            if (matcher.find()) {
                return firstNonNull(matcher.group(1), matcher.group(2));
            }
        }
        return null;
    }

    private static String firstNonNull(String a, String b) {
        return a != null ? a : b;
    }

    void setJobClient(SeatunnelJobClient jobClient) {
        this.jobClient = jobClient;
    }

    void setRestClient(SeatunnelRestClient restClient) {
        this.restClient = restClient;
    }

    SeatunnelJobTracker getTracker() {
        return tracker();
    }

    void setSavepointIntervals(long pollMillis, long clientExitGraceMillis, long timeoutMillis) {
        this.savepointPollMillis = pollMillis;
        this.clientExitGraceMillis = clientExitGraceMillis;
        this.savepointTimeoutMillis = timeoutMillis;
    }

    void setCallBack(TaskCallBack taskCallBack) {
        setTaskCallBack(taskCallBack);
    }

    boolean isSavepointing() {
        return savepointing.get();
    }
}
