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

package org.apache.dolphinscheduler.alert.service;

import org.apache.dolphinscheduler.alert.api.AlertData;
import org.apache.dolphinscheduler.alert.api.AlertResult;
import org.apache.dolphinscheduler.alert.config.AlertConfig;
import org.apache.dolphinscheduler.alert.plugin.AlertPluginManager;
import org.apache.dolphinscheduler.common.enums.AlertStatus;
import org.apache.dolphinscheduler.common.enums.AlertType;
import org.apache.dolphinscheduler.common.utils.DateUtils;
import org.apache.dolphinscheduler.common.utils.JSONUtils;
import org.apache.dolphinscheduler.dao.AlertDao;
import org.apache.dolphinscheduler.dao.entity.Alert;
import org.apache.dolphinscheduler.dao.entity.AlertPluginInstance;
import org.apache.dolphinscheduler.dao.entity.TaskInstance;
import org.apache.dolphinscheduler.dao.repository.TaskInstanceDao;
import org.apache.dolphinscheduler.extract.alert.request.AlertSendResponse;

import org.apache.commons.collections4.CollectionUtils;

import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;

import lombok.extern.slf4j.Slf4j;

import org.springframework.beans.factory.ObjectProvider;
import org.springframework.stereotype.Component;

import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

@Slf4j
@Component
public class AlertSender extends AbstractEventSender<Alert> {

    /**
     * The failed tasks added to the alert of a workflow instance, e.g. listed by the card of Feishu
     */
    static final int MAX_FAILED_TASKS = 5;

    private final AlertDao alertDao;

    private final ObjectProvider<TaskInstanceDao> taskInstanceDao;

    public AlertSender(AlertDao alertDao,
                       AlertPluginManager alertPluginManager,
                       AlertConfig alertConfig,
                       ObjectProvider<TaskInstanceDao> taskInstanceDao) {
        super(alertPluginManager, alertConfig.getWaitTimeout());
        this.alertDao = alertDao;
        this.taskInstanceDao = taskInstanceDao;
    }

    /**
     * sync send alert handler
     *
     * @param alertGroupId alertGroupId
     * @param title        title
     * @param content      content
     * @return AlertSendResponseCommand
     */
    public AlertSendResponse syncHandler(int alertGroupId, String title, String content) {
        List<AlertPluginInstance> alertInstanceList = alertDao.listInstanceByAlertGroupId(alertGroupId);
        AlertData alertData = AlertData.builder()
                .content(content)
                .title(title)
                .build();

        boolean sendResponseStatus = true;
        List<AlertSendResponse.AlertSendResponseResult> sendResponseResults = new ArrayList<>();

        if (CollectionUtils.isEmpty(alertInstanceList)) {
            AlertSendResponse.AlertSendResponseResult alertSendResponseResult =
                    new AlertSendResponse.AlertSendResponseResult();
            String message = String.format("Alert GroupId %s send error : not found alert instance", alertGroupId);
            alertSendResponseResult.setSuccess(false);
            alertSendResponseResult.setMessage(message);
            sendResponseResults.add(alertSendResponseResult);
            log.error("Alert GroupId {} send error : not found alert instance", alertGroupId);
            return new AlertSendResponse(false, sendResponseResults);
        }

        for (AlertPluginInstance instance : alertInstanceList) {
            AlertResult alertResult = doSendEvent(instance, alertData);
            if (alertResult != null) {
                AlertSendResponse.AlertSendResponseResult alertSendResponseResult =
                        new AlertSendResponse.AlertSendResponseResult(
                                alertResult.isSuccess(),
                                alertResult.getMessage());
                sendResponseStatus = sendResponseStatus && alertSendResponseResult.isSuccess();
                sendResponseResults.add(alertSendResponseResult);
            }
        }

        return new AlertSendResponse(sendResponseStatus, sendResponseResults);
    }

    @Override
    public List<AlertPluginInstance> getAlertPluginInstanceList(Alert event) {
        return alertDao.listInstanceByAlertGroupId(event.getAlertGroupId());
    }

    @Override
    public AlertData getAlertData(Alert event) {
        return AlertData.builder()
                .id(event.getId())
                .content(withFailedTasks(event))
                .log(event.getLog())
                .title(event.getTitle())
                .alertType(event.getAlertType().getCode())
                .build();
    }

    @Override
    public Integer getEventId(Alert event) {
        return event.getId();
    }

    @Override
    public void onError(Alert event, String log) {
        alertDao.updateAlert(AlertStatus.EXECUTION_FAILURE, log, event.getId());
    }

    @Override
    public void onPartialSuccess(Alert event, String log) {
        alertDao.updateAlert(AlertStatus.EXECUTION_PARTIAL_SUCCESS, log, event.getId());
    }

    @Override
    public void onSuccess(Alert event, String log) {
        alertDao.updateAlert(AlertStatus.EXECUTION_SUCCESS, log, event.getId());
    }

    /**
     * @return the content of the alert, with the failed tasks of the workflow instance of a workflow alert; the stored
     *         alert is not changed
     */
    String withFailedTasks(Alert event) {
        String content = event.getContent();
        if (event.getAlertType() != AlertType.WORKFLOW_INSTANCE_FAILURE || content == null) {
            return content;
        }
        try {
            ArrayNode items = JSONUtils.parseObject(content, ArrayNode.class);
            if (items == null || items.size() == 0 || !(items.get(0) instanceof ObjectNode)
                    || !items.get(0).hasNonNull("workflowInstanceId")) {
                return content;
            }
            TaskInstanceDao dao = taskInstanceDao.getIfAvailable();
            if (dao == null) {
                return content;
            }
            ObjectNode item = (ObjectNode) items.get(0);
            List<TaskInstance> failed =
                    dao.queryValidTaskListByWorkflowInstanceId(item.get("workflowInstanceId").asInt())
                            .stream()
                            .filter(task -> task.getState() != null
                                    && (task.getState().isFailure() || task.getState().isKill()))
                            .limit(MAX_FAILED_TASKS)
                            .collect(Collectors.toList());
            ArrayNode tasks = item.putArray("failedTasks");
            for (TaskInstance task : failed) {
                ObjectNode node = tasks.addObject();
                node.put("taskInstanceId", task.getId());
                node.put("taskName", task.getName());
                node.put("taskType", task.getTaskType());
                node.put("state", task.getState().name());
                if (task.getEndTime() != null) {
                    node.put("endTime", DateUtils.dateToString(task.getEndTime()));
                }
            }
            return JSONUtils.toJsonString(items);
        } catch (Exception e) {
            log.warn("Add the failed tasks to the alert {} failed", event.getId(), e);
            return content;
        }
    }
}
