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

package org.apache.dolphinscheduler.plugin.alert.feishu;

import org.apache.dolphinscheduler.alert.api.AlertData;
import org.apache.dolphinscheduler.common.utils.JSONUtils;

import java.util.HashMap;
import java.util.Map;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import com.fasterxml.jackson.databind.JsonNode;

public class FeiShuCardTest {

    static final String WORKFLOW_ALERT = "[{\"projectCode\":184525511160128,\"projectName\":\"prod\","
            + "\"owner\":\"admin\",\"workflowInstanceId\":85,\"workflowDefinitionCode\":187099348245920,"
            + "\"workflowInstanceName\":\"dd_mt5_deals-20261025220409934\",\"commandType\":\"START_PROCESS\","
            + "\"workflowExecutionStatus\":\"FAILURE\",\"modifyBy\":\"xxx@163.com\",\"recovery\":\"NO\",\"runTimes\":1,"
            + "\"workflowStartTime\":\"2026-10-25 22:04:10\",\"workflowEndTime\":\"2026-10-26 22:02:41\","
            + "\"workflowHost\":\"10.28.15.65:5678\",\"failedTasks\":[{\"taskInstanceId\":128,"
            + "\"taskName\":\"kafka_mt5_deals_to_pg\",\"taskType\":\"SEATUNNEL\",\"state\":\"FAILURE\","
            + "\"endTime\":\"2026-10-26 22:02:41\"}]}]";

    private static JsonNode card(String content, String uiUrl, String format) {
        Map<String, String> config = new HashMap<>();
        config.put(FeiShuParamsConstants.NAME_WEB_HOOK, "https://open.feishu.cn/hook");
        config.put(FeiShuParamsConstants.NAME_UI_URL, uiUrl);
        config.put(FeiShuParamsConstants.NAME_MESSAGE_FORMAT, format);
        AlertData alert = AlertData.builder().id(1).title("start workflow failed").content(content).build();
        return JSONUtils.parseObject(new FeiShuSender(config).toJsonString(alert), JsonNode.class);
    }

    @Test
    public void testCardOfAFailedWorkflow() {
        JsonNode message = card(WORKFLOW_ALERT, "https://ds.example.com/dolphinscheduler/ui/", null);
        Assertions.assertEquals("interactive", message.get("msg_type").asText());
        JsonNode card = message.get("card");
        Assertions.assertEquals("red", card.at("/header/template").asText());
        Assertions.assertEquals("【DataNexus】工作流失败：dd_mt5_deals（prod）", card.at("/header/title/content").asText());
        String text = card.toString();
        Assertions.assertTrue(text.contains("**耗时**\\n23 小时 58 分"), text);
        Assertions.assertTrue(text.contains("**执行方式**\\n启动工作流"), text);
        Assertions.assertTrue(text.contains("**负责人**\\nadmin"), text);
        Assertions.assertTrue(text.contains("kafka_mt5_deals_to_pg（SEATUNNEL）"), text);
        Assertions.assertTrue(text.contains("[查看日志](https://ds.example.com/dolphinscheduler/ui/projects/"
                + "184525511160128/task/instances?workflowInstanceId=85&taskName=kafka_mt5_deals_to_pg)"), text);
        Assertions.assertTrue(text.contains("\"url\":\"https://ds.example.com/dolphinscheduler/ui/projects/"
                + "184525511160128/workflow/instances/85?code=187099348245920\""), text);
    }

    @Test
    public void testWithoutTheUiUrlNoLink() {
        String text = card(WORKFLOW_ALERT, "", "card").toString();
        Assertions.assertFalse(text.contains("查看日志"), text);
        Assertions.assertFalse(text.contains("\"tag\":\"action\""), text);
        Assertions.assertTrue(text.contains("kafka_mt5_deals_to_pg"), text);
    }

    @Test
    public void testTextForTheOtherAlertsAndTheTextFormat() {
        Assertions.assertEquals("text", card(WORKFLOW_ALERT, "", "text").get("msg_type").asText());
        String taskAlert = "[{\"taskName\":\"t1\",\"taskType\":\"SHELL\"}]";
        Assertions.assertEquals("text", card(taskAlert, "https://ds", null).get("msg_type").asText());
    }

    @Test
    public void testDuration() {
        Assertions.assertEquals("2 天 1 小时 0 分", FeiShuCard.duration("2026-10-01 00:00:00", "2026-10-03 01:00:30"));
        Assertions.assertEquals("5 分 3 秒", FeiShuCard.duration("2026-10-01 00:00:00", "2026-10-01 00:05:03"));
        Assertions.assertEquals("", FeiShuCard.duration("", "2026-10-01 00:05:03"));
    }
}
