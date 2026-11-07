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

package org.apache.dolphinscheduler.ai.seatunnel.agent;

import org.apache.dolphinscheduler.ai.connection.BrowseNode;
import org.apache.dolphinscheduler.ai.connection.ConnectionToolBackend;
import org.apache.dolphinscheduler.ai.connection.ConnectionType;
import org.apache.dolphinscheduler.ai.connection.DescribedField;
import org.apache.dolphinscheduler.ai.connection.ObjectDescription;
import org.apache.dolphinscheduler.ai.connection.SeatunnelConnection;
import org.apache.dolphinscheduler.ai.seatunnel.metadata.ConnectorMetadataRepository;
import org.apache.dolphinscheduler.ai.seatunnel.validation.HoconValidator;
import org.apache.dolphinscheduler.ai.seatunnel.validation.SeatunnelEngineChecker;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import dev.langchain4j.agent.tool.ToolExecutionRequest;
import dev.langchain4j.data.message.AiMessage;
import dev.langchain4j.data.message.UserMessage;
import dev.langchain4j.model.chat.ChatModel;
import dev.langchain4j.model.chat.response.ChatResponse;
import dev.langchain4j.model.output.FinishReason;

/**
 * A target table the user only named in the conversation: the model describes it, the generated config is checked
 * against its structure like a selected table.
 */
public class SeatunnelConfigAgentSinkTableTest {

    private static final SeatunnelConnection DW = new SeatunnelConnection("dw", "DW", ConnectionType.MYSQL,
            Map.of("host", "db", "port", "3306", "database", "dw", "username", "u"), Map.of("password", "p"));

    /** dw.orders: id INT NOT NULL (primary key), note VARCHAR(50) */
    static class Backend implements ConnectionToolBackend {

        public List<SeatunnelConnection> list() {
            return List.of(DW);
        }

        public Optional<SeatunnelConnection> registered(String key) {
            return key.equals("dw") ? Optional.of(DW) : Optional.empty();
        }

        public List<BrowseNode> browse(String key, String parent) {
            return List.of();
        }

        public ObjectDescription describe(String key, String object) {
            return new ObjectDescription("dw.orders", "table", List.of(
                    new DescribedField("id", "INT", false, true, "", ""),
                    new DescribedField("note", "VARCHAR(50)", true, false, "", "")), null, "", List.of());
        }

        public List<BrowseNode> browse(SeatunnelConnection connection, String parent) {
            return List.of();
        }

        public ObjectDescription describe(SeatunnelConnection connection, String object) {
            return describe("dw", object);
        }
    }

    private static String config(String fields) {
        return "env { job.mode = \"BATCH\" }\n"
                + "source { Kafka { bootstrap.servers = \"k:9092\", topic = \"orders\", format = json, "
                + "plugin_output = \"t\", schema { fields { " + fields + " } } } }\n"
                + "sink { Jdbc { plugin_input = \"t\", url = \"jdbc:mysql://db:3306/dw\", "
                + "driver = \"com.mysql.cj.jdbc.Driver\", username = \"u\", password = \"${stconn.dw.password}\", "
                + "generate_sink_sql = true, database = \"dw\", table = \"orders\", primary_keys = [\"id\"] } }";
    }

    private static AiMessage reply(String config) {
        return AiMessage.from("```hocon\n" + config + "\n```\nWrites dw.orders.");
    }

    @Test
    public void testATableDescribedInTheConversationIsChecked() {
        SeatunnelConfigAgentStreamTest.Model model = new SeatunnelConfigAgentStreamTest.Model();
        AiMessage describe = AiMessage.from(ToolExecutionRequest.builder().id("1")
                .name(ConnectionTools.DESCRIBE_OBJECT)
                .arguments("{\"connection\":{\"key\":\"dw\"},\"object\":\"dw.orders\"}").build());
        model.calls.add(handler -> handler.onCompleteResponse(ChatResponse.builder().aiMessage(describe)
                .finishReason(FinishReason.TOOL_EXECUTION).build()));
        model.reply(reply(config("id = int, note = string, extra = string")).text(), FinishReason.STOP);
        model.reply(reply(config("id = int, note = string")).text(), FinishReason.STOP);

        ConnectorMetadataRepository repository = ConnectorMetadataRepository.load("", "2.3.13");
        SeatunnelConfigAgent agent = new SeatunnelConfigAgent(model, (ChatModel) null, 4096, Duration.ofSeconds(10),
                repository, new HoconValidator(repository), new SeatunnelEngineChecker("", Duration.ofSeconds(10)), 3);
        RecordingListener listener = new RecordingListener();
        agent.chat(new SeatunnelChatRequest(List.of(), "sync the orders topic into dw.orders", "",
                Map.of("startupScript", "seatunnel.sh"), List.of(), Map.of(), new Backend(), 1L), listener,
                () -> false);

        Assertions.assertNull(listener.error);
        Assertions.assertNotNull(listener.proposal, listener.done);
        Assertions.assertTrue(listener.proposal.valid(), listener.proposal.localValidation().describe());
        Assertions.assertEquals(1, listener.proposal.fixAttempts());
        Assertions.assertFalse(listener.proposal.script().contains("extra"), listener.proposal.script());
        // the fix request tells the model which field is not a column of the described table
        List<dev.langchain4j.data.message.ChatMessage> fix = model.requests.get(2);
        String fixRequest = ((UserMessage) fix.get(fix.size() - 1)).singleText();
        Assertions.assertTrue(fixRequest.contains("'extra' is not a column of dw.orders"), fixRequest);
    }
}
