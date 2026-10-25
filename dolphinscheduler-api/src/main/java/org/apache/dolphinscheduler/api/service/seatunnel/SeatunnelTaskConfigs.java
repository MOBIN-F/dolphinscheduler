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

package org.apache.dolphinscheduler.api.service.seatunnel;

import org.apache.dolphinscheduler.common.utils.JSONUtils;
import org.apache.dolphinscheduler.dao.entity.TaskDefinition;
import org.apache.dolphinscheduler.plugin.storage.api.StorageOperator;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

/**
 * The config of a SeaTunnel task: its custom script, or its config file in the resource center.
 */
final class SeatunnelTaskConfigs {

    private static final int MAX_CONFIG_LINES = 100000;

    private SeatunnelTaskConfigs() {
    }

    /**
     * @param storage the resource center, null when it is not configured
     * @throws IllegalStateException when the config can not be read, the message tells why
     */
    static String read(TaskDefinition task, StorageOperator storage) {
        ObjectNode params = JSONUtils.parseObject(task.getTaskParams());
        if (params == null) {
            throw new IllegalStateException("the task parameters can not be read");
        }
        JsonNode useCustom = params.path("useCustom");
        if (useCustom.isMissingNode() || useCustom.isNull() || useCustom.asBoolean()) {
            return params.path("rawScript").asText("");
        }
        JsonNode resources = params.path("resourceList");
        String resource = resources.isArray() && resources.size() > 0
                ? resources.get(0).path("resourceName").asText("")
                : "";
        if (resource.isEmpty()) {
            throw new IllegalStateException("the task uses a config file of the resource center, but none is set");
        }
        if (storage == null) {
            throw new IllegalStateException("the resource center is not configured, the config file " + resource
                    + " can not be read");
        }
        try {
            return String.join("\n", storage.fetchFileContent(resource, 0, MAX_CONFIG_LINES));
        } catch (Exception e) {
            throw new IllegalStateException("failed to read the config file " + resource + ": "
                    + SeatunnelObjectExpander.message(e), e);
        }
    }
}
