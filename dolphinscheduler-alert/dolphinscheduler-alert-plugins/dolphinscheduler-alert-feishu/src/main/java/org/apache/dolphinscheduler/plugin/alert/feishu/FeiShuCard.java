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

import org.apache.commons.lang3.StringUtils;

import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.text.ParseException;
import java.text.SimpleDateFormat;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;

/**
 * The interactive card of the alert of a workflow instance: the state, the times, the owner, the failed tasks and the
 * links to the instance and to the tasks.
 */
final class FeiShuCard {

    private static final String BRAND = "DataNexus";

    private static final String TIME_FORMAT = "yyyy-MM-dd HH:mm:ss";

    private static final Map<String, String> STATES = new HashMap<>();

    private static final Map<String, String> COMMANDS = new HashMap<>();

    static {
        STATES.put("SUCCESS", "成功");
        STATES.put("FAILURE", "失败");
        STATES.put("STOP", "已停止");
        STATES.put("PAUSE", "已暂停");
        STATES.put("KILL", "已终止");
        COMMANDS.put("START_PROCESS", "启动工作流");
        COMMANDS.put("SCHEDULER", "定时调度");
        COMMANDS.put("START_FAILURE_TASK_PROCESS", "从失败节点恢复");
        COMMANDS.put("RECOVER_SUSPENDED_PROCESS", "恢复暂停的工作流");
        COMMANDS.put("REPEAT_RUNNING", "重跑");
        COMMANDS.put("COMPLEMENT_DATA", "补数");
        COMMANDS.put("START_CURRENT_TASK_PROCESS", "执行当前任务");
        COMMANDS.put("RECOVER_TOLERANCE_FAULT_PROCESS", "容错恢复");
        COMMANDS.put("RECOVER_SERIAL_WAIT", "串行等待后恢复");
        COMMANDS.put("EXECUTE_TASK", "执行任务");
    }

    private FeiShuCard() {
    }

    /**
     * @param uiUrl the address of the UI of DolphinScheduler, e.g. https://ds.example.com/dolphinscheduler/ui, empty
     *              for no link
     * @return the message of the card, null when the alert is not the one of a workflow instance
     */
    static Map<String, Object> of(AlertData alertData, String uiUrl) {
        if (alertData.getContent() == null) {
            return null;
        }
        JsonNode items = JSONUtils.parseObject(alertData.getContent(), JsonNode.class);
        if (!(items instanceof ArrayNode) || items.size() == 0 || !items.get(0).hasNonNull("workflowInstanceName")) {
            return null;
        }
        JsonNode item = items.get(0);
        String state = text(item, "workflowExecutionStatus");
        boolean success = "SUCCESS".equals(state);
        String project = text(item, "projectName");
        String instance = text(item, "workflowInstanceName");
        String workflow = instance.replaceAll("-\\d{17}$", "");
        String base = StringUtils.removeEnd(StringUtils.trimToEmpty(uiUrl), "/");

        Map<String, Object> header = new LinkedHashMap<>();
        header.put("template", success ? "green" : "red");
        header.put("title", plain("【" + BRAND + "】工作流" + (success ? "成功" : STATES.getOrDefault(state, "失败"))
                + "：" + workflow + "（" + project + "）"));

        List<Object> fields = new ArrayList<>();
        fields.add(field("项目", project));
        fields.add(field("工作流实例", instance));
        fields.add(field("状态", STATES.getOrDefault(state, state)));
        fields.add(field("执行方式", COMMANDS.getOrDefault(text(item, "commandType"), text(item, "commandType"))));
        fields.add(field("开始时间", text(item, "workflowStartTime")));
        fields.add(field("结束时间", text(item, "workflowEndTime")));
        fields.add(field("耗时", duration(text(item, "workflowStartTime"), text(item, "workflowEndTime"))));
        fields.add(field("运行次数", text(item, "runTimes")));
        fields.add(field("负责人", text(item, "owner")));
        fields.add(field("最后修改人", text(item, "modifyBy")));
        fields.add(field("Master", text(item, "workflowHost")));

        List<Object> elements = new ArrayList<>();
        Map<String, Object> info = new LinkedHashMap<>();
        info.put("tag", "div");
        info.put("fields", fields);
        elements.add(info);

        JsonNode tasks = item.get("failedTasks");
        if (tasks instanceof ArrayNode && tasks.size() > 0) {
            StringBuilder text = new StringBuilder("**失败任务**");
            for (JsonNode task : tasks) {
                String name = text(task, "taskName");
                text.append("\n• ").append(name).append("（").append(text(task, "taskType")).append("）");
                if (!text(task, "endTime").isEmpty()) {
                    text.append("  ").append(text(task, "endTime"));
                }
                if (!base.isEmpty()) {
                    text.append("  [查看日志](").append(base).append("/projects/").append(text(item, "projectCode"))
                            .append("/task/instances?workflowInstanceId=").append(text(item, "workflowInstanceId"))
                            .append("&taskName=").append(encode(name)).append(")");
                }
            }
            elements.add(hr());
            elements.add(markdown(text.toString()));
        }
        if (!base.isEmpty()) {
            Map<String, Object> button = new LinkedHashMap<>();
            button.put("tag", "button");
            button.put("text", plain("查看工作流实例"));
            button.put("type", success ? "default" : "danger");
            button.put("url", base + "/projects/" + text(item, "projectCode") + "/workflow/instances/"
                    + text(item, "workflowInstanceId") + "?code=" + text(item, "workflowDefinitionCode"));
            Map<String, Object> action = new LinkedHashMap<>();
            action.put("tag", "action");
            action.put("actions", java.util.Collections.singletonList(button));
            elements.add(action);
        }

        Map<String, Object> config = new LinkedHashMap<>();
        config.put("wide_screen_mode", true);
        Map<String, Object> card = new LinkedHashMap<>();
        card.put("config", config);
        card.put("header", header);
        card.put("elements", elements);
        Map<String, Object> message = new LinkedHashMap<>();
        message.put("msg_type", "interactive");
        message.put("card", card);
        return message;
    }

    /**
     * @return e.g. 23 小时 58 分, empty when a time is unknown
     */
    static String duration(String start, String end) {
        if (start.isEmpty() || end.isEmpty()) {
            return "";
        }
        try {
            SimpleDateFormat format = new SimpleDateFormat(TIME_FORMAT);
            long seconds = Math.max(0, (format.parse(end).getTime() - format.parse(start).getTime()) / 1000);
            long days = seconds / 86400;
            long hours = seconds % 86400 / 3600;
            long minutes = seconds % 3600 / 60;
            if (days > 0) {
                return days + " 天 " + hours + " 小时 " + minutes + " 分";
            }
            if (hours > 0) {
                return hours + " 小时 " + minutes + " 分";
            }
            return minutes > 0 ? minutes + " 分 " + seconds % 60 + " 秒" : seconds + " 秒";
        } catch (ParseException e) {
            return "";
        }
    }

    private static Map<String, Object> field(String name, String value) {
        Map<String, Object> field = new LinkedHashMap<>();
        field.put("is_short", true);
        Map<String, Object> text = new LinkedHashMap<>();
        text.put("tag", "lark_md");
        text.put("content", "**" + name + "**\n" + (value.isEmpty() ? "-" : value));
        field.put("text", text);
        return field;
    }

    private static Map<String, Object> markdown(String content) {
        Map<String, Object> text = new LinkedHashMap<>();
        text.put("tag", "lark_md");
        text.put("content", content);
        Map<String, Object> div = new LinkedHashMap<>();
        div.put("tag", "div");
        div.put("text", text);
        return div;
    }

    private static Map<String, Object> hr() {
        Map<String, Object> hr = new LinkedHashMap<>();
        hr.put("tag", "hr");
        return hr;
    }

    private static Map<String, Object> plain(String content) {
        Map<String, Object> text = new LinkedHashMap<>();
        text.put("tag", "plain_text");
        text.put("content", content);
        return text;
    }

    private static String text(JsonNode node, String field) {
        JsonNode value = node == null ? null : node.get(field);
        return value == null || value.isNull() ? "" : value.asText();
    }

    private static String encode(String value) {
        try {
            return URLEncoder.encode(value, StandardCharsets.UTF_8.name());
        } catch (java.io.UnsupportedEncodingException e) {
            return value;
        }
    }
}
