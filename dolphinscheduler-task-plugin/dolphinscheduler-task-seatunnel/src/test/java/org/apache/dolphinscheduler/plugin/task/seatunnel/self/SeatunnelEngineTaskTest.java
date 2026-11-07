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

import org.apache.dolphinscheduler.common.utils.JSONUtils;
import org.apache.dolphinscheduler.plugin.task.api.TaskCallBack;
import org.apache.dolphinscheduler.plugin.task.api.TaskException;
import org.apache.dolphinscheduler.plugin.task.api.TaskExecutionContext;
import org.apache.dolphinscheduler.plugin.task.api.enums.DataType;
import org.apache.dolphinscheduler.plugin.task.api.enums.Direct;
import org.apache.dolphinscheduler.plugin.task.api.model.ApplicationInfo;
import org.apache.dolphinscheduler.plugin.task.api.model.Property;
import org.apache.dolphinscheduler.plugin.task.seatunnel.DeployModeEnum;

import org.apache.commons.io.FileUtils;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

public class SeatunnelEngineTaskTest {

    private static final long JOB_ID = 1165977496017960968L;

    private static final String SCRIPT = "env {\n"
            + "  job.mode = \"STREAMING\"\n"
            + "}\n"
            + "source {\n"
            + "  FakeSource {}\n"
            + "}\n"
            + "sink {\n"
            + "  Console {}\n"
            + "}";

    @TempDir
    Path dir;

    private MockedStatic<FileUtils> mockedStaticFileUtils;

    private SeatunnelJobClient jobClient;

    private SeatunnelRestClient restClient;

    @BeforeEach
    public void setUp() {
        mockedStaticFileUtils = Mockito.mockStatic(FileUtils.class);
        jobClient = Mockito.mock(SeatunnelJobClient.class);
        restClient = Mockito.mock(SeatunnelRestClient.class);
        Mockito.when(restClient.isAvailable()).thenReturn(true);
        Mockito.when(restClient.getMetricsIntervalSeconds()).thenReturn(60);
    }

    @AfterEach
    public void after() {
        mockedStaticFileUtils.close();
    }

    @Test
    public void testJobName() {
        Assertions.assertEquals("orders", SeatunnelEngineTask.jobName("env {\n  job.name = \"orders\"\n}", null));
        Assertions.assertEquals("orders", SeatunnelEngineTask.jobName("env {\n  job.name = orders\n}", null));
        Assertions.assertEquals("orders",
                SeatunnelEngineTask.jobName("{\"env\":{\"job.mode\":\"BATCH\",\"job.name\":\"orders\"}}", null));
        Assertions.assertEquals("my job", SeatunnelEngineTask.jobName(SCRIPT, "-n 'my job'"));
        Assertions.assertEquals("other", SeatunnelEngineTask.jobName(SCRIPT, "--async --name other"));
        Assertions.assertEquals("cli", SeatunnelEngineTask.jobName("env {\n  job.name = \"orders\"\n}", "-n cli"));
        Assertions.assertNull(SeatunnelEngineTask.jobName(SCRIPT, "--async"));
        Assertions.assertNull(SeatunnelEngineTask.jobName(SCRIPT, null));
    }

    @Test
    public void testNameTheJobAfterTheTask() throws Exception {
        String options = String.join(" ", task(SCRIPT, DeployModeEnum.cluster, null).buildOptions());
        Assertions.assertTrue(options.endsWith("--deploy-mode cluster -n 'kafka_orders_to_pg'"), options);

        String named = SCRIPT.replace("job.mode", "job.name = \"orders\"\n  job.mode");
        options = String.join(" ", task(named, DeployModeEnum.cluster, null).buildOptions());
        Assertions.assertFalse(options.contains(" -n "), options);

        options = String.join(" ", task(SCRIPT, DeployModeEnum.local, null).buildOptions());
        Assertions.assertFalse(options.contains(" -n "), options);

        options = String.join(" ", task(SCRIPT, DeployModeEnum.cluster, "-n other").buildOptions());
        Assertions.assertTrue(options.endsWith("--deploy-mode cluster -n other"), options);
    }

    @Test
    public void testRefuseASecondRunOfARunningJob() throws Exception {
        SeatunnelEngineTask task = task(SCRIPT, DeployModeEnum.cluster, null);
        task.buildOptions();

        Mockito.when(restClient.runningJobs()).thenReturn(Arrays.asList(
                new SeatunnelJobClient.Job(1L, "kafka_orders_to_pg", "FINISHED"),
                new SeatunnelJobClient.Job(JOB_ID, "kafka_orders_to_pg", "RUNNING")));
        TaskException e = Assertions.assertThrows(TaskException.class, task::beforeSubmit);
        Assertions.assertTrue(e.getMessage().contains(String.valueOf(JOB_ID)), e.getMessage());
        Mockito.verifyNoInteractions(jobClient);

        Mockito.when(restClient.runningJobs()).thenReturn(Collections.singletonList(
                new SeatunnelJobClient.Job(1L, "kafka_orders_to_pg", "FAILED")));
        Assertions.assertDoesNotThrow(task::beforeSubmit);

        // without the REST API, seatunnel.sh -l
        Mockito.when(restClient.runningJobs()).thenThrow(new IOException("Connection refused"));
        Mockito.when(jobClient.jobs()).thenReturn(Collections.singletonList(
                new SeatunnelJobClient.Job(JOB_ID, "kafka_orders_to_pg", "RUNNING")));
        Assertions.assertThrows(TaskException.class, task::beforeSubmit);

        // the cluster could not be asked: submit anyway
        Mockito.when(jobClient.jobs()).thenReturn(null);
        Assertions.assertDoesNotThrow(task::beforeSubmit);
    }

    @Test
    public void testTrackTheJobAfterTheClientExited() throws Exception {
        SeatunnelEngineTask task = task(SCRIPT, DeployModeEnum.cluster, null);
        writeSubmitLog();

        Mockito.when(restClient.jobInfo(JOB_ID)).thenThrow(new IOException("Connection refused"))
                .thenReturn(info("RUNNING", 10), info("RUNNING", 20), info("FINISHED", 30));
        Mockito.when(jobClient.jobStatus(JOB_ID)).thenReturn(null);
        Assertions.assertEquals(EXIT_CODE_SUCCESS, task.afterClientExit(1));

        Mockito.reset(restClient);
        Mockito.when(restClient.isAvailable()).thenReturn(true);
        Mockito.when(restClient.jobInfo(JOB_ID)).thenReturn(info("RUNNING", 10), info("FAILED", 10));
        Assertions.assertEquals(EXIT_CODE_FAILURE, task.afterClientExit(1));

        Mockito.when(restClient.jobInfo(JOB_ID)).thenReturn(info("FAILED", 3));
        Assertions.assertEquals(1, task.afterClientExit(1));

        Mockito.when(restClient.jobInfo(JOB_ID)).thenReturn(info(SeatunnelJobClient.NOT_FOUND, -1));
        Assertions.assertEquals(1, task.afterClientExit(1));

        // the cluster does not answer any more
        Mockito.when(restClient.jobInfo(JOB_ID)).thenReturn(info("RUNNING", 1))
                .thenThrow(new IOException("Connection refused"));
        Assertions.assertEquals(EXIT_CODE_FAILURE, task.afterClientExit(1));
    }

    @Test
    public void testTrackWithSeatunnelShWithoutTheRestApi() throws Exception {
        SeatunnelEngineTask task = task(SCRIPT, DeployModeEnum.cluster, null);
        writeSubmitLog();
        Mockito.when(restClient.isAvailable()).thenReturn(false);
        Mockito.when(jobClient.jobStatus(JOB_ID)).thenReturn("RUNNING", "RUNNING", "FINISHED");

        Assertions.assertEquals(EXIT_CODE_SUCCESS, task.afterClientExit(1));
        Mockito.verify(restClient, Mockito.never()).jobInfo(JOB_ID);
    }

    @Test
    public void testKeepTheExitCodeWithoutASubmittedJob() throws Exception {
        SeatunnelEngineTask task = task(SCRIPT, DeployModeEnum.cluster, null);
        Assertions.assertEquals(EXIT_CODE_SUCCESS, task.afterClientExit(EXIT_CODE_SUCCESS));
        Assertions.assertEquals(EXIT_CODE_KILL, task.afterClientExit(EXIT_CODE_KILL));
        // no log of a submit
        Assertions.assertEquals(1, task.afterClientExit(1));
        Mockito.verifyNoInteractions(jobClient);
        Mockito.verify(restClient, Mockito.never()).jobInfo(Mockito.anyLong());

        writeSubmitLog();
        Assertions.assertEquals(1, task(SCRIPT, DeployModeEnum.local, null).afterClientExit(1));
        Mockito.verifyNoInteractions(jobClient);
    }

    @Test
    public void testCancelTheTrackedJob() throws Exception {
        SeatunnelEngineTask task = task(SCRIPT, DeployModeEnum.cluster, null);
        writeSubmitLog();
        Mockito.when(restClient.jobInfo(JOB_ID)).thenReturn(info("RUNNING", 1));

        CompletableFuture<Integer> exit = CompletableFuture.supplyAsync(() -> {
            try {
                return task.afterClientExit(1);
            } catch (InterruptedException e) {
                throw new IllegalStateException(e);
            }
        });
        Mockito.verify(restClient, Mockito.timeout(5000).atLeast(2)).jobInfo(JOB_ID);
        task.cancelApplication();

        Assertions.assertEquals(EXIT_CODE_KILL, exit.get(5, TimeUnit.SECONDS));
        Mockito.verify(restClient).stopJob(JOB_ID);
        Mockito.verify(jobClient, Mockito.never()).cancel(JOB_ID);
    }

    @Test
    public void testCancelWithSeatunnelShWhenTheRestApiFails() throws Exception {
        SeatunnelEngineTask task = task(SCRIPT, DeployModeEnum.cluster, null);
        writeSubmitLog();
        Mockito.when(restClient.jobInfo(JOB_ID)).thenReturn(info("RUNNING", 1));
        Mockito.doThrow(new IOException("Connection refused")).when(restClient).stopJob(JOB_ID);
        Mockito.when(jobClient.cancel(JOB_ID)).thenReturn(true);

        CompletableFuture<Integer> exit = CompletableFuture.supplyAsync(() -> {
            try {
                return task.afterClientExit(1);
            } catch (InterruptedException e) {
                throw new IllegalStateException(e);
            }
        });
        Mockito.verify(restClient, Mockito.timeout(5000).atLeast(2)).jobInfo(JOB_ID);
        task.cancelApplication();

        Assertions.assertEquals(EXIT_CODE_KILL, exit.get(5, TimeUnit.SECONDS));
        Mockito.verify(jobClient).cancel(JOB_ID);
    }

    @Test
    public void testRestoreTheSavepointOfTheLastRun() throws Exception {
        Map<String, Property> params = new HashMap<>();
        params.put(SeatunnelEngineTask.RESTORE_JOB_ID_PARAM, property(SeatunnelEngineTask.RESTORE_JOB_ID_PARAM,
                String.valueOf(JOB_ID)));
        String options = String.join(" ", task(SCRIPT, DeployModeEnum.cluster, null, params, false).buildOptions());
        Assertions.assertTrue(options.endsWith("-n 'kafka_orders_to_pg' -r " + JOB_ID), options);

        options = String.join(" ", task(SCRIPT, DeployModeEnum.local, null, params, false).buildOptions());
        Assertions.assertFalse(options.contains(" -r "), options);

        options = String.join(" ", task(SCRIPT, DeployModeEnum.cluster, "-r 123", params, false).buildOptions());
        Assertions.assertTrue(options.endsWith("-n 'kafka_orders_to_pg' -r 123"), options);

        // not checked, or checked without a savepoint: as configured
        Map<String, Property> notRestored = new HashMap<>();
        notRestored.put(SeatunnelEngineTask.AVAILABLE_JOB_ID_PARAM,
                property(SeatunnelEngineTask.AVAILABLE_JOB_ID_PARAM, String.valueOf(JOB_ID)));
        notRestored.put(SeatunnelEngineTask.RESTORE_MISSING_PARAM,
                property(SeatunnelEngineTask.RESTORE_MISSING_PARAM, "true"));
        options = String.join(" ", task(SCRIPT, DeployModeEnum.cluster, null, notRestored, false).buildOptions());
        Assertions.assertFalse(options.contains(" -r "), options);

        Assertions.assertNull(SeatunnelEngineTask.restoreJobId(null));
        Assertions.assertNull(SeatunnelEngineTask.restoreJobId(Collections.singletonMap(
                SeatunnelEngineTask.RESTORE_JOB_ID_PARAM, property(SeatunnelEngineTask.RESTORE_JOB_ID_PARAM, ""))));
    }

    @Test
    public void testARestoredJobUsesUpTheSavepoint() throws Exception {
        Map<String, Property> params = Collections.singletonMap(SeatunnelEngineTask.RESTORE_JOB_ID_PARAM,
                property(SeatunnelEngineTask.RESTORE_JOB_ID_PARAM, String.valueOf(JOB_ID)));
        SeatunnelEngineTask task = task(SCRIPT, DeployModeEnum.cluster, null, params, false);
        TaskCallBack callBack = callBack(task);
        task.buildOptions();
        Mockito.when(restClient.runningJobs()).thenReturn(Collections.emptyList());
        task.beforeSubmit();
        Assertions.assertTrue(reported(callBack).isEmpty());

        // the cluster is not back yet: the client exits before it submitted the job, the savepoint is not used
        Assertions.assertEquals(1, task.afterClientExit(1));
        Assertions.assertTrue(reported(callBack).isEmpty());

        // the restored job failed
        writeSubmitLog();
        Mockito.when(restClient.jobInfo(JOB_ID)).thenReturn(info("FAILED", 3));
        Assertions.assertEquals(1, task.afterClientExit(1));
        Assertions.assertEquals(SeatunnelEngineTask.JOB_APP_LINK + JOB_ID, last(reported(callBack)));
    }

    @Test
    public void testAJobStoppedWithASavepointStopsTheTask() throws Exception {
        SeatunnelEngineTask task = task(SCRIPT, DeployModeEnum.cluster, null);
        TaskCallBack callBack = callBack(task);
        writeSubmitLog("Job (" + JOB_ID + ") end with state SAVEPOINT_DONE");
        Assertions.assertEquals(EXIT_CODE_KILL, task.afterClientExit(EXIT_CODE_SUCCESS));
        Assertions.assertEquals(SeatunnelEngineTask.SAVEPOINT_APP_LINK + JOB_ID, last(reported(callBack)));

        writeSubmitLog("Job (" + JOB_ID + ") end with state FINISHED");
        Assertions.assertEquals(EXIT_CODE_SUCCESS, task.afterClientExit(EXIT_CODE_SUCCESS));
        Assertions.assertEquals(SeatunnelEngineTask.JOB_APP_LINK + JOB_ID, last(reported(callBack)));
        Mockito.verifyNoInteractions(jobClient);
    }

    @Test
    public void testATrackedJobStoppedWithASavepoint() throws Exception {
        SeatunnelEngineTask task = task(SCRIPT, DeployModeEnum.cluster, null);
        TaskCallBack callBack = callBack(task);
        writeSubmitLog();
        Mockito.when(restClient.jobInfo(JOB_ID)).thenReturn(info("RUNNING", 1), info("DOING_SAVEPOINT", 2),
                info(SeatunnelJobClient.SAVEPOINT_DONE, 2));
        Assertions.assertEquals(EXIT_CODE_KILL, task.afterClientExit(1));
        Assertions.assertEquals(SeatunnelEngineTask.SAVEPOINT_APP_LINK + JOB_ID, last(reported(callBack)));
    }

    @Test
    public void testStopTheTaskWithASavepoint() throws Exception {
        SeatunnelEngineTask task = task(SCRIPT, DeployModeEnum.cluster, null, Collections.emptyMap(), true);
        TaskCallBack callBack = callBack(task);
        writeSubmitLog();
        Mockito.when(restClient.stopJobWithSavepoint(Mockito.eq(JOB_ID), Mockito.anyInt())).thenReturn(true);
        Mockito.when(restClient.jobInfo(JOB_ID)).thenReturn(info("DOING_SAVEPOINT", 1),
                info(SeatunnelJobClient.SAVEPOINT_DONE, 1));

        task.cancelApplication();
        Mockito.verify(restClient, Mockito.timeout(5000)).stopJobWithSavepoint(Mockito.eq(JOB_ID), Mockito.anyInt());
        awaitSavepoint(task);
        Mockito.verify(restClient, Mockito.never()).stopJob(JOB_ID);
        Mockito.verify(jobClient, Mockito.never()).cancel(JOB_ID);

        // the client exits by itself once the job stopped
        writeSubmitLog("Job (" + JOB_ID + ") end with state SAVEPOINT_DONE");
        Assertions.assertEquals(EXIT_CODE_KILL, task.afterClientExit(EXIT_CODE_SUCCESS));
        Assertions.assertEquals(SeatunnelEngineTask.SAVEPOINT_APP_LINK + JOB_ID, last(reported(callBack)));
    }

    @Test
    public void testCancelTheJobWhenTheSavepointOfAStopFails() throws Exception {
        SeatunnelEngineTask task = task(SCRIPT, DeployModeEnum.cluster, null, Collections.emptyMap(), true);
        writeSubmitLog();
        Mockito.when(restClient.stopJobWithSavepoint(Mockito.eq(JOB_ID), Mockito.anyInt()))
                .thenThrow(new IOException("HTTP 500"));
        Mockito.when(jobClient.savepoint(Mockito.eq(JOB_ID), Mockito.anyLong())).thenReturn(false);
        Mockito.when(restClient.jobInfo(JOB_ID)).thenReturn(info("RUNNING", 1));

        task.cancelApplication();
        Mockito.verify(restClient, Mockito.timeout(5000)).stopJob(JOB_ID);
        Mockito.verify(jobClient).savepoint(Mockito.eq(JOB_ID), Mockito.anyLong());
    }

    @Test
    public void testCancelTheJobWhenTheSavepointOfAStopTimesOut() throws Exception {
        SeatunnelEngineTask task = task(SCRIPT, DeployModeEnum.cluster, null, Collections.emptyMap(), true);
        writeSubmitLog();
        Mockito.when(restClient.stopJobWithSavepoint(Mockito.eq(JOB_ID), Mockito.anyInt())).thenReturn(false);
        Mockito.when(restClient.jobInfo(JOB_ID)).thenReturn(info("DOING_SAVEPOINT", 1));

        task.cancelApplication();
        Mockito.verify(restClient, Mockito.timeout(5000)).stopJob(JOB_ID);
        Mockito.verify(jobClient, Mockito.never()).savepoint(Mockito.anyLong(), Mockito.anyLong());
    }

    @Test
    public void testASavepointThatFailsKeepsTheJobRunning() throws Exception {
        SeatunnelEngineTask task = task(SCRIPT, DeployModeEnum.cluster, null);
        writeSubmitLog();
        Mockito.when(restClient.stopJobWithSavepoint(Mockito.eq(JOB_ID), Mockito.anyInt())).thenReturn(false);
        Mockito.when(restClient.jobInfo(JOB_ID)).thenReturn(info("RUNNING", 1));

        task.savePoint();
        Mockito.verify(restClient, Mockito.timeout(5000)).stopJobWithSavepoint(Mockito.eq(JOB_ID), Mockito.anyInt());
        awaitSavepoint(task);
        Mockito.verify(restClient, Mockito.never()).stopJob(JOB_ID);
        Mockito.verify(jobClient, Mockito.never()).cancel(JOB_ID);
    }

    @Test
    public void testSavePointNeedsASubmittedJobOfTheCluster() throws Exception {
        Assertions.assertThrows(TaskException.class, task(SCRIPT, DeployModeEnum.cluster, null)::savePoint);
        writeSubmitLog();
        Assertions.assertThrows(TaskException.class, task(SCRIPT, DeployModeEnum.local, null)::savePoint);
        Mockito.verify(restClient, Mockito.never()).stopJobWithSavepoint(Mockito.anyLong(), Mockito.anyInt());
    }

    @Test
    public void testStopWithoutAJobSubmittedYet() throws Exception {
        SeatunnelEngineTask task = task(SCRIPT, DeployModeEnum.cluster, null, Collections.emptyMap(), true);
        task.cancelApplication();
        Assertions.assertFalse(task.isSavepointing());
        Mockito.verify(restClient, Mockito.never()).stopJobWithSavepoint(Mockito.anyLong(), Mockito.anyInt());
    }

    private static Property property(String name, String value) {
        return new Property(name, Direct.IN, DataType.VARCHAR, value);
    }

    private static TaskCallBack callBack(SeatunnelEngineTask task) {
        TaskCallBack callBack = Mockito.mock(TaskCallBack.class);
        task.setCallBack(callBack);
        return callBack;
    }

    private static List<String> reported(TaskCallBack callBack) {
        ArgumentCaptor<ApplicationInfo> captor = ArgumentCaptor.forClass(ApplicationInfo.class);
        Mockito.verify(callBack, Mockito.atLeast(0)).updateRemoteApplicationInfo(Mockito.anyInt(), captor.capture());
        return captor.getAllValues().stream().map(ApplicationInfo::getAppIds)
                .collect(java.util.stream.Collectors.toList());
    }

    private static String last(List<String> values) {
        Assertions.assertFalse(values.isEmpty());
        return values.get(values.size() - 1);
    }

    private static void awaitSavepoint(SeatunnelEngineTask task) throws InterruptedException {
        long until = System.currentTimeMillis() + 5000;
        while (task.isSavepointing() && System.currentTimeMillis() < until) {
            Thread.sleep(10);
        }
        Assertions.assertFalse(task.isSavepointing());
    }

    private static SeatunnelRestClient.JobInfo info(String status, long count) {
        return new SeatunnelRestClient.JobInfo(JOB_ID, status, "2026-10-24 10:00:00",
                SeatunnelJobClient.isEnded(status) ? "2026-10-24 10:05:00" : null,
                "FAILED".equals(status) ? "AssertConnectorException: Rule validate failed" : null,
                count, count, count);
    }

    private void writeSubmitLog() throws Exception {
        writeSubmitLog(null);
    }

    /**
     * @param end what the client logs at the end of the job, null when it did not end
     */
    private void writeSubmitLog(String end) throws Exception {
        String log = "[INFO] 2026-10-23 19:38:18.285 +0800 -  -> 2026-10-23 19:38:18,285 "
                + "INFO  [o.a.s.e.c.j.ClientJobProxy    ] [main] - Submit job finished, job id: " + JOB_ID
                + ", job name: kafka_orders_to_pg\n";
        if (end != null) {
            log += "[INFO] 2026-10-23 20:38:18.285 +0800 -  -> 2026-10-23 20:38:18,285 "
                    + "INFO  [o.a.s.e.c.j.ClientJobProxy    ] [main] - " + end + "\n";
        }
        Files.write(dir.resolve("task.log"), log.getBytes(StandardCharsets.UTF_8));
    }

    private SeatunnelEngineTask task(String script, DeployModeEnum deployMode, String others) {
        return task(script, deployMode, others, Collections.emptyMap(), false);
    }

    private SeatunnelEngineTask task(String script, DeployModeEnum deployMode, String others,
                                     Map<String, Property> params, boolean stopWithSavepoint) {
        SeatunnelEngineParameters parameters = new SeatunnelEngineParameters(deployMode, others);
        parameters.setStopWithSavepoint(stopWithSavepoint);
        parameters.setStartupScript("seatunnel.sh");
        parameters.setUseCustom(true);
        parameters.setRawScript(script);

        TaskExecutionContext context = new TaskExecutionContext();
        context.setExecutePath(dir.toString());
        context.setTaskAppId("1_1");
        context.setTaskName("kafka_orders_to_pg");
        context.setLogPath(dir.resolve("task.log").toString());
        context.setPrepareParamsMap(params);
        context.setTaskParams(JSONUtils.toJsonString(parameters));

        SeatunnelEngineTask task = new SeatunnelEngineTask(context);
        task.init();
        task.setJobClient(jobClient);
        task.setRestClient(restClient);
        task.getTracker().setIntervals(10, 10, 10, 50);
        task.setSavepointIntervals(10, 100, 200);
        return task;
    }
}
