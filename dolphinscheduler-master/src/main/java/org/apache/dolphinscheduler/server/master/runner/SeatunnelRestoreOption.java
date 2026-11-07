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

import org.apache.commons.lang3.StringUtils;

import java.util.Iterator;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

/**
 * "Restore from savepoint" of a run of a workflow instance: whether its SeaTunnel tasks restore their last
 * savepoints. It is the field {@code seatunnelRestore} of the command param of the workflow instance, which every
 * start, rerun and recovery of the failed tasks sets again: it is only for that run.
 */
public final class SeatunnelRestoreOption {

    /**
     * The startup parameter the start dialog sends when "restore from savepoint" is checked; it is moved to
     * {@link #FIELD} and is not a parameter of the workflow instance
     */
    public static final String START_PARAM = "SEATUNNEL_RESTORE_FROM_SAVEPOINT";

    static final String FIELD = "seatunnelRestore";

    private static final String COMMAND_PARAMS = "commandParams";

    private SeatunnelRestoreOption() {
    }

    /**
     * @return the command param of a start without {@link #START_PARAM}, with {@link #FIELD} set from it
     */
    public static String normalizeStart(String commandParam) {
        ObjectNode node = parse(commandParam);
        if (node == null) {
            return commandParam;
        }
        boolean restore = false;
        JsonNode params = node.get(COMMAND_PARAMS);
        if (params instanceof ArrayNode) {
            Iterator<JsonNode> iterator = params.iterator();
            while (iterator.hasNext()) {
                JsonNode param = iterator.next();
                if (START_PARAM.equals(param.path("prop").asText(null))) {
                    restore = restore || Boolean.parseBoolean(StringUtils.trim(param.path("value").asText("")));
                    iterator.remove();
                }
            }
        }
        node.put(FIELD, restore);
        return JSONUtils.toJsonString(node);
    }

    /**
     * @return the command param with {@link #FIELD} set
     */
    public static String withRestore(String commandParam, boolean restore) {
        ObjectNode node = parse(commandParam);
        if (node == null) {
            return commandParam;
        }
        node.put(FIELD, restore);
        return JSONUtils.toJsonString(node);
    }

    /**
     * @return whether the run of the command param restores the savepoints, false when it does not tell
     */
    public static boolean isRestore(String commandParam) {
        ObjectNode node = parse(commandParam);
        return node != null && node.path(FIELD).asBoolean(false);
    }

    private static ObjectNode parse(String commandParam) {
        if (StringUtils.isBlank(commandParam)) {
            return null;
        }
        try {
            JsonNode node = JSONUtils.parseObject(commandParam, JsonNode.class);
            return node instanceof ObjectNode ? (ObjectNode) node : null;
        } catch (Exception e) {
            // not a command param of a workflow instance: the option is off, the param is kept as it is
            return null;
        }
    }
}
