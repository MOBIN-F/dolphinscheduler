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

package org.apache.dolphinscheduler.server.master.runner;

import org.apache.dolphinscheduler.common.utils.JSONUtils;
import org.apache.dolphinscheduler.extract.master.command.ICommandParam;
import org.apache.dolphinscheduler.extract.master.command.ReRunWorkflowCommandParam;
import org.apache.dolphinscheduler.extract.master.command.RunWorkflowCommandParam;
import org.apache.dolphinscheduler.plugin.task.api.enums.DataType;
import org.apache.dolphinscheduler.plugin.task.api.enums.Direct;
import org.apache.dolphinscheduler.plugin.task.api.model.Property;

import java.util.Arrays;
import java.util.Collections;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

public class SeatunnelRestoreOptionTest {

    @Test
    public void testTheStartParamBecomesTheOption() {
        String commandParam = JSONUtils.toJsonString(RunWorkflowCommandParam.builder()
                .startNodes(Collections.singletonList(1L))
                .commandParams(Arrays.asList(
                        new Property("dt", Direct.IN, DataType.VARCHAR, "2026-11-03"),
                        new Property(SeatunnelRestoreOption.START_PARAM, Direct.IN, DataType.VARCHAR, "true")))
                .timeZone("Asia/Shanghai")
                .build());

        String normalized = SeatunnelRestoreOption.normalizeStart(commandParam);
        Assertions.assertTrue(SeatunnelRestoreOption.isRestore(normalized));
        ICommandParam parsed = JSONUtils.parseObject(normalized, ICommandParam.class);
        Assertions.assertTrue(parsed instanceof RunWorkflowCommandParam);
        Assertions.assertEquals(1, parsed.getCommandParams().size());
        Assertions.assertEquals("dt", parsed.getCommandParams().get(0).getProp());
        Assertions.assertEquals(Collections.singletonList(1L), parsed.getStartNodes());
        Assertions.assertEquals("Asia/Shanghai", parsed.getTimeZone());
        Assertions.assertTrue(((RunWorkflowCommandParam) parsed).isSeatunnelRestore());

        // not checked, or no start params
        String notChecked = SeatunnelRestoreOption.normalizeStart(commandParam.replace("\"true\"", "\"false\""));
        Assertions.assertFalse(SeatunnelRestoreOption.isRestore(notChecked));
        Assertions.assertFalse(notChecked.contains(SeatunnelRestoreOption.START_PARAM));
        String plain = JSONUtils.toJsonString(RunWorkflowCommandParam.builder().build());
        Assertions.assertFalse(SeatunnelRestoreOption.isRestore(SeatunnelRestoreOption.normalizeStart(plain)));
        Assertions.assertNull(SeatunnelRestoreOption.normalizeStart(null));
    }

    @Test
    public void testEveryRunSetsTheOptionAgain() {
        String started = SeatunnelRestoreOption.normalizeStart(JSONUtils.toJsonString(RunWorkflowCommandParam
                .builder()
                .commandParams(Collections.singletonList(
                        new Property(SeatunnelRestoreOption.START_PARAM, Direct.IN, DataType.VARCHAR, "true")))
                .build()));
        Assertions.assertTrue(SeatunnelRestoreOption.isRestore(started));

        String rerun = JSONUtils.toJsonString(ReRunWorkflowCommandParam.builder().workflowInstanceId(1)
                .seatunnelRestore(false).build());
        String afterRerun = SeatunnelRestoreOption.withRestore(started,
                SeatunnelRestoreOption.isRestore(rerun));
        Assertions.assertFalse(SeatunnelRestoreOption.isRestore(afterRerun));
        Assertions
                .assertTrue(JSONUtils.parseObject(afterRerun, ICommandParam.class) instanceof RunWorkflowCommandParam);

        String checkedRerun = JSONUtils.toJsonString(ReRunWorkflowCommandParam.builder().workflowInstanceId(1)
                .seatunnelRestore(true).build());
        Assertions.assertTrue(SeatunnelRestoreOption.isRestore(
                SeatunnelRestoreOption.withRestore(afterRerun, SeatunnelRestoreOption.isRestore(checkedRerun))));

        // the command of a recovery of a stopped instance that restores the savepoints
        String recovery = SeatunnelRestoreOption.withRestore("{}", true);
        Assertions.assertTrue(SeatunnelRestoreOption.isRestore(recovery));
        Assertions.assertTrue(SeatunnelRestoreOption.isRestore(SeatunnelRestoreOption.withRestore(afterRerun,
                SeatunnelRestoreOption.isRestore(recovery))));

        Assertions.assertFalse(SeatunnelRestoreOption.isRestore(null));
        Assertions.assertFalse(SeatunnelRestoreOption.isRestore("not json"));
        Assertions.assertNull(SeatunnelRestoreOption.withRestore(null, true));
    }
}
