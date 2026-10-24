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
import static org.apache.dolphinscheduler.plugin.task.api.TaskConstants.EXIT_CODE_SUCCESS;

import java.io.IOException;
import java.util.List;
import java.util.stream.Collectors;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import org.slf4j.LoggerFactory;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;

public class SeatunnelJobTrackerTest {

    private static final long JOB_ID = 1166191798448553990L;

    private SeatunnelRestClient restClient;

    private SeatunnelJobClient jobClient;

    private ListAppender<ILoggingEvent> appender;

    @BeforeEach
    public void setUp() {
        restClient = Mockito.mock(SeatunnelRestClient.class);
        jobClient = Mockito.mock(SeatunnelJobClient.class);
        Mockito.when(restClient.isAvailable()).thenReturn(true);
        Mockito.when(restClient.getMetricsIntervalSeconds()).thenReturn(60);
        appender = new ListAppender<>();
        appender.start();
        ((Logger) LoggerFactory.getLogger(SeatunnelJobTracker.class)).addAppender(appender);
    }

    @AfterEach
    public void after() {
        ((Logger) LoggerFactory.getLogger(SeatunnelJobTracker.class)).detachAppender(appender);
    }

    private List<String> lines() {
        return appender.list.stream().map(ILoggingEvent::getFormattedMessage).collect(Collectors.toList());
    }

    private SeatunnelJobTracker tracker() {
        SeatunnelJobTracker tracker = new SeatunnelJobTracker(restClient, jobClient, () -> false);
        // a progress at every poll after the first one
        tracker.setIntervals(20, 1, 10, 100);
        return tracker;
    }

    private static SeatunnelRestClient.JobInfo info(String status, long read, long write, long committed) {
        return new SeatunnelRestClient.JobInfo(JOB_ID, status, "2026-10-24 10:00:00",
                SeatunnelJobClient.isEnded(status) ? "2026-10-24 10:05:30" : null,
                "FAILED".equals(status) ? "AssertConnectorException: Rule validate failed" : null, read, write,
                committed);
    }

    @Test
    public void testWriteTheProgressLikeTheClient() throws Exception {
        Mockito.when(restClient.jobInfo(JOB_ID)).thenReturn(info("RUNNING", 100, 100, 97),
                info("RUNNING", 108, 108, 105), info("FINISHED", 120, 120, 120));

        Assertions.assertEquals(EXIT_CODE_SUCCESS, tracker().track(JOB_ID, 1,
                "Job (1166191798448553990) end with unknown state, and throw Exception: OperationTimeoutException"));

        List<String> lines = lines();
        Assertions.assertTrue(lines.get(0).contains("原因：Job (1166191798448553990) end with unknown state"),
                lines.get(0));
        Assertions.assertTrue(lines.get(0).contains("已由 DolphinScheduler 接管"), lines.get(0));
        Assertions.assertTrue(lines.contains("           Job Progress Information（由 DolphinScheduler 跟踪）"));
        Assertions.assertTrue(lines.contains("Job Id                    : 1166191798448553990"));
        Assertions.assertTrue(lines.contains("Read Count So Far         :                 108"));
        Assertions.assertTrue(lines.contains("Write Attempt Count So Far:                 108"));
        Assertions.assertTrue(lines.contains("Write Committed Count So Far:                 105"));
        Assertions.assertTrue(lines.contains("Commit Rate               :              97.22%"));
        Assertions.assertTrue(lines.stream().anyMatch(line -> line.startsWith("Average Read Count        :")
                && line.endsWith("/s")));
        Assertions.assertTrue(lines.contains("SeaTunnel 集群中作业 1166191798448553990 的状态：RUNNING -> FINISHED"));
        Assertions.assertTrue(lines.contains("           Job Statistic Information（由 DolphinScheduler 跟踪）"));
        Assertions.assertTrue(lines.contains("Total Time(s)             :                 330"));
        Assertions.assertTrue(lines.contains("Total Read Count          :                 120"));
    }

    @Test
    public void testLogEachFailureReasonOnce() throws Exception {
        Mockito.when(restClient.jobInfo(JOB_ID)).thenReturn(info("RUNNING", 1, 1, 1))
                .thenThrow(new IOException("http://node01:8080 ConnectException: Connection refused"))
                .thenThrow(new IOException("http://node01:8080 ConnectException: Connection refused"))
                .thenThrow(new IOException("http://node01:8080 ConnectException: Connection refused"))
                .thenReturn(info("FAILED", 3, 3, 3));
        Mockito.when(jobClient.jobStatus(JOB_ID)).thenReturn(null);
        Mockito.when(jobClient.lastError()).thenReturn("seatunnel.sh -j 1166191798448553990 exited with 1");

        Assertions.assertEquals(EXIT_CODE_FAILURE, tracker().track(JOB_ID, 1, null));

        List<String> lines = lines();
        Assertions.assertEquals(1, lines.stream().filter(line -> line.contains("Connection refused")).count(), lines
                .toString());
        Assertions.assertTrue(lines.stream().anyMatch(line -> line.contains("seatunnel.sh -j 1166191798448553990 "
                + "exited with 1")));
        Assertions.assertTrue(lines.stream().anyMatch(line -> line.contains("期间失败 3 次")), lines.toString());
        Assertions.assertTrue(lines.contains("SeaTunnel 作业 1166191798448553990 失败："
                + "AssertConnectorException: Rule validate failed"));
    }

    @Test
    public void testFallBackToSeatunnelShWhenTheRestApiFails() throws Exception {
        Mockito.when(restClient.jobInfo(JOB_ID))
                .thenThrow(new IOException("http://node01:8080 ConnectException: Connection refused"));
        Mockito.when(jobClient.jobStatus(JOB_ID)).thenReturn("RUNNING", "RUNNING", "RUNNING", "FINISHED");

        Assertions.assertEquals(EXIT_CODE_SUCCESS, tracker().track(JOB_ID, 1, null));

        List<String> lines = lines();
        Assertions.assertEquals(1, lines.stream().filter(line -> line.contains("改用 seatunnel.sh 查询")
                && line.contains("Connection refused")).count(), lines.toString());
        Assertions.assertTrue(lines.contains("SeaTunnel 集群中作业 1166191798448553990 的状态为 RUNNING"));
        Assertions.assertTrue(lines.stream().noneMatch(line -> line.contains("Job Progress Information")));
    }

    @Test
    public void testWaitWhileTheNewMasterRestoresTheJob() throws Exception {
        // right after a master switch: UNKNOWABLE, then the restored job runs
        Mockito.when(restClient.jobInfo(JOB_ID)).thenReturn(info("UNKNOWABLE", 0, 0, 0),
                info("UNKNOWABLE", 0, 0, 0), info("RUNNING", 5, 5, 5), info("RUNNING", 6, 6, 6),
                info("FINISHED", 7, 7, 7));

        Assertions.assertEquals(EXIT_CODE_SUCCESS, tracker().track(JOB_ID, 1, null));

        List<String> lines = lines();
        Assertions.assertEquals(1, lines.stream().filter(line -> line.contains("UNKNOWABLE")).count(),
                lines.toString());
        Assertions.assertTrue(lines.stream().anyMatch(line -> line.contains("已由 DolphinScheduler 接管")));

        // still UNKNOWABLE after the retries: failed
        Mockito.reset(restClient);
        Mockito.when(restClient.isAvailable()).thenReturn(true);
        Mockito.when(restClient.getMetricsIntervalSeconds()).thenReturn(60);
        Mockito.when(restClient.jobInfo(JOB_ID)).thenReturn(info("UNKNOWABLE", 0, 0, 0));
        Assertions.assertEquals(1, tracker().track(JOB_ID, 1, null));
    }

    @Test
    public void testAnEndedJobIsNotTakenOver() throws Exception {
        Mockito.when(restClient.jobInfo(JOB_ID)).thenReturn(info("FINISHED", 5, 5, 5));
        Assertions.assertEquals(EXIT_CODE_SUCCESS, tracker().track(JOB_ID, 1, null));
        Mockito.when(restClient.jobInfo(JOB_ID)).thenReturn(info("CANCELED", 5, 5, 5));
        Assertions.assertEquals(1, tracker().track(JOB_ID, 1, null));
        Assertions.assertTrue(lines().stream().noneMatch(line -> line.contains("接管")));
    }

    @Test
    public void testRow() {
        Assertions.assertEquals("Commit Rate               :              94.44%",
                SeatunnelJobTracker.row("Commit Rate", "94.44%"));
        Assertions.assertEquals("Write Committed Count So Far:                  51",
                SeatunnelJobTracker.row("Write Committed Count So Far", 51));
    }
}
