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

import java.io.File;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

public class SeatunnelJobClientTest {

    private static final String JOB_STATUS_OUTPUT = "2026-10-23 20:27:01,120 INFO  [c.h.c.LifecycleService        ] "
            + "[main] - hz.client_1 [seatunnel] [5.1] HazelcastClient 5.1 (20220228 - 21f20e7) is CLIENT_CONNECTED\n"
            + "\n"
            + "Members [3] {\n"
            + "\tMember [localhost]:5801 - 1da6f976-beaf-4530-a0c6-f8d44f69f58a [master node]\n"
            + "}\n"
            + "\n"
            + "{\"jobId\":1165989658228686851,\"jobName\":\"SeaTunnel_Job\",\"jobStatus\":\"RUNNING\","
            + "\"submitTime\":1792758397654,\"startTime\":1792758397728,\"finishTime\":null,"
            + "\"pipelineStateMapperMap\":{}}\n"
            + "2026-10-23 20:27:01,402 INFO  [s.c.s.s.c.ClientExecuteCommand] [main] - Closed SeaTunnel client......\n";

    private static final String JOB_LIST_OUTPUT = "Members [3] {\n"
            + "\tMember [localhost]:5801 - 1da6f976-beaf-4530-a0c6-f8d44f69f58a [master node]\n"
            + "}\n"
            + "\n"
            + "Job ID               Job Name              Job Status  Submit Time              Start Time"
            + "               Finished Time            \n"
            + "-------------------  --------------------  ----------  -----------------------  "
            + "-----------------------  -----------------------  \n"
            + "1165989658228686851  kafka_orders_to_pg    RUNNING     2026-10-23 20:26:37.654  2026-10-23 20:26:37.728  \n"
            + "1165989658228686000  订单 同步               FINISHED    2026-10-23 19:26:37.654  2026-10-23 19:26:37.728  "
            + "2026-10-23 19:30:37.728  \n"
            + "2026-10-23 20:27:01,402 INFO  [s.c.s.s.c.ClientExecuteCommand] [main] - Closed SeaTunnel client......\n";

    @Test
    public void testParseEndState() {
        String reason = SeatunnelJobClient
                .parseClientExitReason("2026-11-02 10:00:00,000 INFO  [o.a.s.e.c.j.ClientJobProxy    ]"
                        + " [main] - Job (1165977496017960968) end with state SAVEPOINT_DONE\n");
        Assertions.assertEquals("SAVEPOINT_DONE", SeatunnelJobClient.parseEndState(reason, 1165977496017960968L));
        Assertions.assertNull(SeatunnelJobClient.parseEndState(reason, 1L));
        Assertions.assertEquals("FAILED",
                SeatunnelJobClient.parseEndState("Job (1) end with state FAILED", 1L));
        Assertions.assertNull(SeatunnelJobClient.parseEndState("Job (1) end with unknown state, and throw ...", 1L));
        Assertions.assertNull(SeatunnelJobClient.parseEndState(null, 1L));
    }

    @Test
    public void testParseJobStatus() {
        Assertions.assertEquals("RUNNING", SeatunnelJobClient.parseJobStatus(JOB_STATUS_OUTPUT));
        Assertions.assertEquals(SeatunnelJobClient.NOT_FOUND,
                SeatunnelJobClient.parseJobStatus("Members [1] {\n}\n\n{\"err\":\"jobId : 123 not found\"}\n"));
        Assertions.assertNull(SeatunnelJobClient.parseJobStatus("Exception in thread \"main\" ...\n"));
        Assertions.assertNull(SeatunnelJobClient.parseJobStatus(null));
    }

    @Test
    public void testParseJobs() {
        List<SeatunnelJobClient.Job> jobs = SeatunnelJobClient.parseJobs(JOB_LIST_OUTPUT);
        Assertions.assertEquals(2, jobs.size());
        Assertions.assertEquals(1165989658228686851L, jobs.get(0).getId());
        Assertions.assertEquals("kafka_orders_to_pg", jobs.get(0).getName());
        Assertions.assertEquals("RUNNING", jobs.get(0).getStatus());
        Assertions.assertEquals("订单 同步", jobs.get(1).getName());
        Assertions.assertEquals("FINISHED", jobs.get(1).getStatus());
        Assertions.assertTrue(SeatunnelJobClient.parseJobs("").isEmpty());
    }

    @Test
    public void testIsEnded() {
        Assertions.assertTrue(SeatunnelJobClient.isEnded("FINISHED"));
        Assertions.assertTrue(SeatunnelJobClient.isEnded("FAILED"));
        Assertions.assertTrue(SeatunnelJobClient.isEnded("CANCELED"));
        Assertions.assertFalse(SeatunnelJobClient.isEnded("RUNNING"));
        Assertions.assertFalse(SeatunnelJobClient.isEnded("PENDING"));
        Assertions.assertFalse(SeatunnelJobClient.isEnded("FAILING"));
        // told while a new master restores the job
        Assertions.assertFalse(SeatunnelJobClient.isEnded("UNKNOWABLE"));
    }

    @Test
    public void testSubmittedJobId(@TempDir Path dir) throws Exception {
        File log = dir.resolve("task.log").toFile();
        Files.write(log.toPath(), ("[INFO] 2026-10-23 19:38:18.285 +0800 -  -> 2026-10-23 19:38:18,285 INFO  "
                + "[o.a.s.e.c.j.ClientJobProxy    ] [main] - Start submit job, job id: 1165977496017960968, with plugin jar\n"
                + "[INFO] 2026-10-23 19:38:18.285 +0800 -  -> 2026-10-23 19:38:18,285 INFO  "
                + "[o.a.s.e.c.j.ClientJobProxy    ] [main] - Submit job finished, job id: 1165977496017960968, "
                + "job name: kafka_stream\n").getBytes(StandardCharsets.UTF_8));
        Assertions.assertEquals(1165977496017960968L, SeatunnelJobClient.submittedJobId(log.getPath()));

        Files.write(log.toPath(), "Exception: the config is invalid\n".getBytes(StandardCharsets.UTF_8));
        Assertions.assertNull(SeatunnelJobClient.submittedJobId(log.getPath()));
        Assertions.assertNull(SeatunnelJobClient.submittedJobId(dir.resolve("missing.log").toString()));
    }

    @Test
    public void testClientExitReason() {
        String log =
                "[INFO] 2026-10-24 09:15:54.135 INFO  -  -> 2026-10-24 09:15:54,135 ERROR [o.a.s.e.c.j.ClientJobProxy    ] "
                        + "[main] - Job (1166181211870068738) end with unknown state, and throw Exception: "
                        + "java.util.concurrent.ExecutionException: com.hazelcast.core.OperationTimeoutException: timed out\n"
                        + "[INFO] 2026-10-24 09:15:54.135 INFO  -  ->     at java.base/java.util.concurrent.CompletableFuture\n";
        Assertions.assertEquals("Job (1166181211870068738) end with unknown state, and throw Exception: "
                + "java.util.concurrent.ExecutionException: com.hazelcast.core.OperationTimeoutException: timed out",
                SeatunnelJobClient.parseClientExitReason(log));
        Assertions.assertNull(SeatunnelJobClient.parseClientExitReason("nothing\n"));
    }

    @Test
    public void testErrorLines() {
        Assertions.assertEquals(": 2026-10-24 09:16:11,717 ERROR [o.a.s.c.s.SeaTunnel] [main] - Fatal Error | "
                + "Caused by: java.lang.IllegalStateException: Unable to connect to any cluster.",
                SeatunnelJobClient.errorLines("2026-10-24 09:16:11,700 INFO  [main] - Trying to connect\n"
                        + "2026-10-24 09:16:11,717 ERROR [o.a.s.c.s.SeaTunnel] [main] - Fatal Error\n"
                        + "Caused by: java.lang.IllegalStateException: Unable to connect to any cluster.\n"));
        Assertions.assertEquals(": bash: java: command not found",
                SeatunnelJobClient.errorLines("line 1\nbash: java: command not found\n"));
        Assertions.assertEquals("", SeatunnelJobClient.errorLines(""));
    }
}
