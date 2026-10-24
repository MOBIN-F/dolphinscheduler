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

import org.apache.dolphinscheduler.common.utils.JSONUtils;
import org.apache.dolphinscheduler.plugin.task.api.TaskException;
import org.apache.dolphinscheduler.plugin.task.api.TaskExecutionContext;
import org.apache.dolphinscheduler.plugin.task.seatunnel.Constants;
import org.apache.dolphinscheduler.plugin.task.seatunnel.DeployModeEnum;
import org.apache.dolphinscheduler.plugin.task.seatunnel.SeatunnelTask;

import org.apache.commons.lang3.StringUtils;

import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import lombok.extern.slf4j.Slf4j;

@Slf4j
public class SeatunnelEngineTask extends SeatunnelTask {

    /**
     * The exit code of a SeaTunnel client whose job failed, or that lost the job
     */
    private static final int CLIENT_FAILURE = 1;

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
        if (exitStatusCode != CLIENT_FAILURE || !isClusterMode()) {
            return exitStatusCode;
        }
        Long jobId = SeatunnelJobClient.submittedJobId(taskRequest.getLogPath());
        if (jobId == null) {
            return exitStatusCode;
        }
        trackedJobId = jobId;
        if (cancelled) {
            cancelJob(jobId);
            return EXIT_CODE_KILL;
        }
        return tracker().track(jobId, exitStatusCode, SeatunnelJobClient.clientExitReason(taskRequest.getLogPath()));
    }

    @Override
    public void cancelApplication() throws TaskException {
        cancelled = true;
        Long jobId = trackedJobId;
        if (jobId != null) {
            cancelJob(jobId);
        }
        super.cancelApplication();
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
}
