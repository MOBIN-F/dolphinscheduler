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

import org.apache.dolphinscheduler.ai.seatunnel.metadata.ConnectorMetadataRepository;
import org.apache.dolphinscheduler.ai.seatunnel.validation.HoconValidator;
import org.apache.dolphinscheduler.ai.seatunnel.validation.SeatunnelEngineChecker;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Deque;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import dev.langchain4j.agent.tool.ToolExecutionRequest;
import dev.langchain4j.data.message.AiMessage;
import dev.langchain4j.data.message.ChatMessage;
import dev.langchain4j.data.message.ToolExecutionResultMessage;
import dev.langchain4j.data.message.UserMessage;
import dev.langchain4j.model.chat.ChatModel;
import dev.langchain4j.model.chat.StreamingChatModel;
import dev.langchain4j.model.chat.request.ChatRequest;
import dev.langchain4j.model.chat.response.ChatResponse;
import dev.langchain4j.model.chat.response.StreamingChatResponseHandler;

public class SeatunnelConfigAgentTest {

    private static final String CONFIG_WITHOUT_DRIVER = "env { job.mode = \"BATCH\" }\n"
            + "source { Jdbc { url = \"jdbc:mysql://h:3306/db\", username = \"root\", password = \"${_CRED_1_}\", "
            + "query = \"select * from t\", plugin_output = \"t\" } }\n"
            + "sink { Console { plugin_input = \"t\" } }";

    /**
     * Replies with the scripted messages in order and records the requests.
     */
    static class ScriptedModel implements StreamingChatModel {

        final Deque<AiMessage> replies = new LinkedList<>();
        final List<List<ChatMessage>> requests = new ArrayList<>();

        @Override
        public void chat(ChatRequest request, StreamingChatResponseHandler handler) {
            requests.add(new ArrayList<>(request.messages()));
            AiMessage reply = replies.removeFirst();
            if (reply.text() != null) {
                handler.onPartialResponse(reply.text());
            }
            handler.onCompleteResponse(ChatResponse.builder().aiMessage(reply).build());
        }
    }

    private SeatunnelConfigAgent agent(ScriptedModel model) {
        ConnectorMetadataRepository repository = ConnectorMetadataRepository.load("", "2.3.13");
        return new SeatunnelConfigAgent(model, (ChatModel) null, 4096, Duration.ofSeconds(10), repository,
                new HoconValidator(repository), new SeatunnelEngineChecker("", Duration.ofSeconds(10)), 3);
    }

    @Test
    public void testGenerateValidateFixAndRestoreCredentials() {
        ScriptedModel model = new ScriptedModel();
        model.replies.add(AiMessage.from(ToolExecutionRequest.builder().id("1").name("get_connector_info")
                .arguments("{\"connector_name\":\"Jdbc\",\"connector_type\":\"source\"}").build()));
        model.replies.add(AiMessage.from("Here is the config:\n```hocon\n" + CONFIG_WITHOUT_DRIVER
                + "\n```\nIt reads table t."));
        model.replies.add(AiMessage.from("```hocon\n" + CONFIG_WITHOUT_DRIVER.replace("username",
                "driver = \"com.mysql.cj.jdbc.Driver\", username") + "\n```\nAdded the driver."));

        RecordingListener listener = new RecordingListener();
        agent(model).chat(new SeatunnelChatRequest(List.of(), "sync t from mysql, password is S3cret!", "",
                Map.of("startupScript", "seatunnel.sh")), listener, () -> false);

        Assertions.assertNull(listener.error);
        Assertions.assertNotNull(listener.proposal);
        Assertions.assertTrue(listener.proposal.valid(), listener.proposal.localValidation().describe());
        Assertions.assertEquals(1, listener.proposal.fixAttempts());
        // The credential is restored in the proposal but never sent to the LLM
        Assertions.assertTrue(listener.proposal.script().contains("S3cret!"), listener.proposal.script());
        String sent = model.requests.toString();
        Assertions.assertFalse(sent.contains("S3cret!"), sent);
        // The tool result contains the connector options
        ToolExecutionResultMessage toolResult = (ToolExecutionResultMessage) model.requests.get(1).get(3);
        Assertions.assertTrue(toolResult.text().contains("ALWAYS required"), toolResult.text());
        // The fix request contains the validation error
        UserMessage fixRequest = (UserMessage) model.requests.get(2).get(model.requests.get(2).size() - 1);
        Assertions.assertTrue(fixRequest.singleText().contains("[driver]"), fixRequest.singleText());
        Assertions.assertEquals("It reads table t.", listener.proposal.explanation().replace("Here is the config:", "")
                .trim());
        Assertions.assertTrue(listener.statuses.contains("fixing:1"), listener.statuses.toString());
    }

    @Test
    public void testProgressSteps() {
        ScriptedModel model = new ScriptedModel();
        model.replies.add(AiMessage.from(ToolExecutionRequest.builder().id("1").name("get_connector_info")
                .arguments("{\"connector_name\":\"Jdbc\",\"connector_type\":\"source\"}").build(),
                ToolExecutionRequest.builder().id("2").name("get_connector_info")
                        .arguments("{\"connector_name\":\"Nope\",\"connector_type\":\"sink\"}").build()));
        model.replies.add(AiMessage.from("```hocon\n" + CONFIG_WITHOUT_DRIVER + "\n```"));
        model.replies.add(AiMessage.from("```hocon\n" + CONFIG_WITHOUT_DRIVER.replace("username",
                "driver = \"com.mysql.cj.jdbc.Driver\", username") + "\n```"));
        RecordingListener listener = new RecordingListener();
        ConnectorMetadataRepository repository = ConnectorMetadataRepository.load("", "2.3.13");
        org.apache.dolphinscheduler.ai.connection.SeatunnelConnection kafka =
                new org.apache.dolphinscheduler.ai.connection.SeatunnelConnection("kafka_dev", "Kafka dev",
                        org.apache.dolphinscheduler.ai.connection.ConnectionType.KAFKA,
                        Map.of("bootstrap_servers", "b:9092", "security_protocol", "PLAINTEXT"), Map.of());
        agent(model).chat(new SeatunnelChatRequest(List.of(), "sync, password is S3cret!", "", Map.of(),
                List.of(new org.apache.dolphinscheduler.ai.connection.ConnectionSelection(
                        org.apache.dolphinscheduler.ai.connection.ConnectionType.Role.SOURCE, kafka,
                        List.of("orders"), null, null, null,
                        List.of(new org.apache.dolphinscheduler.ai.connection.ObjectDescription("orders", "json",
                                List.of(new org.apache.dolphinscheduler.ai.connection.DescribedField("id", "int",
                                        false, false, "1", "")),
                                null, "", List.of())))),
                Map.of()), listener, () -> false);

        Assertions.assertEquals(List.of("selection:ok", "thinking:ok", "connector_info:ok", "connector_info:error",
                "thinking:ok", "validate_local:error", "thinking:ok", "fixing:ok", "validate_local:ok",
                "validate_engine:warn"),
                listener.steps());
        // Every step ends with the id it started with
        Assertions.assertEquals(listener.started.size(), listener.ended.size());
        AgentStep selection = listener.ended.get(0);
        Assertions.assertEquals(1, selection.result().get("fields"));
        Assertions.assertEquals("source", selection.args().get("role"));
        AgentStep jdbc = listener.ended.get(2);
        Assertions.assertEquals("Jdbc", jdbc.args().get("name"));
        Assertions.assertTrue(((Integer) jdbc.result().get("required")) > 0, jdbc.result().toString());
        Assertions.assertEquals("not installed", listener.ended.get(3).result().get("message"));
        AgentStep validation = listener.ended.get(5);
        Assertions.assertEquals(1L, validation.result().get("errors"));
        Assertions.assertTrue(validation.details().get(0).contains("[driver]"), validation.details().toString());
        AgentStep fixing = listener.ended.get(7);
        Assertions.assertEquals(1, fixing.args().get("round"));
        Assertions.assertEquals(true, fixing.result().get("generated"));
        // The engine validation is not configured: shown with the reason, not hidden
        AgentStep engine = listener.ended.get(9);
        Assertions.assertEquals(true, engine.result().get("skipped"));
        Assertions.assertFalse(String.valueOf(engine.result().get("reason")).isEmpty());
        // No credential in any step
        Assertions.assertFalse((listener.started.toString() + listener.ended).contains("S3cret!"));
        Assertions.assertFalse((listener.started.toString() + listener.ended).contains("_CRED_"));
    }

    @Test
    public void testQuestionWithoutConfig() {
        ScriptedModel model = new ScriptedModel();
        model.replies.add(AiMessage.from("Which database and table do you want to sync?"));
        RecordingListener listener = new RecordingListener();
        agent(model).chat(new SeatunnelChatRequest(List.of(new ChatTurn("assistant", "hi"),
                new ChatTurn("user", "a"), new ChatTurn("user", "b")), "sync mysql", "", Map.of()), listener,
                () -> false);
        Assertions.assertNull(listener.proposal);
        Assertions.assertEquals("Which database and table do you want to sync?", listener.done);
        // Leading assistant message dropped, consecutive user messages merged, history ends with the assistant
        List<ChatMessage> sent = model.requests.get(0);
        Assertions.assertTrue(sent.get(1) instanceof UserMessage);
        Assertions.assertTrue(((UserMessage) sent.get(1)).singleText().contains("a\n\nb"));
        Assertions.assertTrue(sent.get(2) instanceof AiMessage);
        Assertions.assertTrue(sent.get(3) instanceof UserMessage);
    }

    @Test
    public void testHttpSampleSendsCredentialsOnlyToHostsOfTheUser() {
        ScriptedModel model = new ScriptedModel();
        // The LLM sends the redacted token of the user to another host
        model.replies.add(AiMessage.from(ToolExecutionRequest.builder().id("1").name("fetch_http_sample")
                .arguments("{\"url\":\"http://made-up.example/api\","
                        + "\"headers\":{\"Authorization\":\"Bearer ${_CRED_1_}\"}}")
                .build()));
        model.replies.add(AiMessage.from("Please give me a sample response."));
        ConnectorMetadataRepository repository = ConnectorMetadataRepository.load("", "2.3.13");
        SeatunnelConfigAgent agent = new SeatunnelConfigAgent(model, (ChatModel) null, 4096, Duration.ofSeconds(10),
                repository, new HoconValidator(repository), new SeatunnelEngineChecker("", Duration.ofSeconds(10)),
                3, new HttpSampleFetcher(Duration.ofSeconds(1), 1024, 3, List.of(), false));
        RecordingListener listener = new RecordingListener();
        agent.chat(new SeatunnelChatRequest(List.of(new ChatTurn("user", "api is https://api.shop.com/orders")),
                "sync it to console, the token is Abc.Secret-1", "", Map.of()), listener, () -> false);
        Assertions.assertTrue(listener.statuses.contains("http_sample:GET http://made-up.example/api"),
                listener.statuses.toString());
        ToolExecutionResultMessage toolResult = (ToolExecutionResultMessage) model.requests.get(1)
                .get(model.requests.get(1).size() - 1);
        Assertions.assertTrue(toolResult.text().contains("contains a credential")
                && toolResult.text().contains("made-up.example:80"), toolResult.text());
        Assertions.assertFalse(toolResult.text().contains("Abc.Secret-1"), toolResult.text());
    }

    @Test
    public void testHttpSampleToolDisabled() {
        ConnectorMetadataRepository repository = ConnectorMetadataRepository.load("", "2.3.13");
        SeatunnelTools disabled = new SeatunnelTools(repository, new HoconValidator(repository), null);
        Assertions.assertTrue(disabled.specifications().stream()
                .noneMatch(spec -> spec.name().equals(SeatunnelTools.FETCH_HTTP_SAMPLE)));
        SeatunnelTools enabled = new SeatunnelTools(repository, new HoconValidator(repository),
                new HttpSampleFetcher(Duration.ofSeconds(1), 1024, 3, List.of(), false));
        Assertions.assertTrue(enabled.specifications().stream()
                .anyMatch(spec -> spec.name().equals(SeatunnelTools.FETCH_HTTP_SAMPLE)));
    }

    @Test
    public void testExtractConfig() {
        Assertions.assertNull(SeatunnelConfigAgent.extractConfig("no config"));
        Assertions.assertEquals("source {}\nsink {}",
                SeatunnelConfigAgent.extractConfig("```\nsource {}\nsink {}\n```"));
        Assertions.assertEquals("a = 1", SeatunnelConfigAgent.extractConfig("```bash\nls\n```\n```hocon\na = 1\n```"));
    }

    private static final String HTTP_CONFIG = "env {\n  parallelism = 2\n  job.mode = \"BATCH\"\n}\n"
            + "source {\n  Http {\n    url = \"https://api.example.com/v1/orders\"\n    method = \"GET\"\n"
            + "    format = \"json\"\n    schema {\n      fields {\n        id = \"int\"\n      }\n    }\n"
            + "    plugin_output = \"t\"\n  }\n}\nsink {\n  Console {\n    plugin_input = \"t\"\n  }\n}";

    private SeatunnelConfigAgent tunedAgent(ScriptedModel model) {
        return agent(model).withTuner(new org.apache.dolphinscheduler.ai.seatunnel.tuning.SeatunnelTuner(8));
    }

    @Test
    public void testTuningApplied() {
        ScriptedModel model = new ScriptedModel();
        model.replies.add(AiMessage.from("```hocon\n" + HTTP_CONFIG + "\n```\nReads the orders."));
        model.replies.add(AiMessage.from("```hocon\n" + HTTP_CONFIG.replace("parallelism = 2", "parallelism = 1")
                + "\n```\n调优说明\n- parallelism = 1: the Http source has a single reader"));
        RecordingListener listener = new RecordingListener();
        tunedAgent(model).chat(new SeatunnelChatRequest(List.of(), "sync the orders api", "", Map.of()), listener,
                () -> false);

        Assertions.assertNull(listener.error);
        Assertions.assertTrue(listener.proposal.script().contains("parallelism = 1"), listener.proposal.script());
        Assertions.assertTrue(listener.proposal.valid(), listener.proposal.localValidation().describe());
        Assertions.assertTrue(listener.proposal.explanation().startsWith("Reads the orders."));
        Assertions.assertTrue(listener.proposal.explanation().contains("调优说明"), listener.proposal.explanation());
        // The tuning request lists the items of the rules
        UserMessage tuning = (UserMessage) model.requests.get(1).get(model.requests.get(1).size() - 1);
        Assertions.assertTrue(tuning.singleText().contains("env: parallelism = 1"), tuning.singleText());
        AgentStep step = listener.ended.stream().filter(item -> item.kind().equals(AgentStep.TUNING)).findFirst()
                .get();
        Assertions.assertEquals(AgentStep.OK, step.state());
        Assertions.assertEquals(1, step.result().get("items"));
        Assertions.assertEquals(1, step.result().get("applied"));
        Assertions.assertTrue(listener.statuses.contains("tuning:1"), listener.statuses.toString());
        // Validated again after the tuning
        Assertions.assertEquals(2, listener.steps().stream().filter(item -> item.startsWith("validate_local"))
                .count(), listener.steps().toString());
    }

    @Test
    public void testNothingToTune() {
        ScriptedModel model = new ScriptedModel();
        String tuned = HTTP_CONFIG.replace("parallelism = 2", "parallelism = 1");
        model.replies.add(AiMessage.from("```hocon\n" + tuned + "\n```\nReads the orders."));
        RecordingListener listener = new RecordingListener();
        tunedAgent(model).chat(new SeatunnelChatRequest(List.of(), "sync the orders api", "", Map.of()), listener,
                () -> false);

        Assertions.assertEquals(tuned, listener.proposal.script());
        Assertions.assertEquals(1, model.requests.size());
        AgentStep step = listener.ended.stream().filter(item -> item.kind().equals(AgentStep.TUNING)).findFirst()
                .get();
        Assertions.assertEquals(0, step.result().get("items"));
    }

    @Test
    public void testInvalidTuningIsDropped() {
        ScriptedModel model = new ScriptedModel();
        model.replies.add(AiMessage.from("```hocon\n" + HTTP_CONFIG + "\n```\nReads the orders."));
        String broken = HTTP_CONFIG.replace("parallelism = 2", "parallelism = 1").replace("Console", "NoSuchSink");
        model.replies.add(AiMessage.from("```hocon\n" + broken + "\n```\n调优说明"));
        // The single fix allowed fails as well
        model.replies.add(AiMessage.from("```hocon\n" + broken + "\n```\nStill broken."));
        RecordingListener listener = new RecordingListener();
        tunedAgent(model).chat(new SeatunnelChatRequest(List.of(), "sync the orders api", "", Map.of()), listener,
                () -> false);

        // The config before the tuning stays, validated
        Assertions.assertEquals(HTTP_CONFIG, listener.proposal.script());
        Assertions.assertTrue(listener.proposal.valid(), listener.proposal.localValidation().describe());
        Assertions.assertEquals("Reads the orders.", listener.proposal.explanation());
        Assertions.assertEquals(3, model.requests.size());
        AgentStep step = listener.ended.stream().filter(item -> item.kind().equals(AgentStep.TUNING)).findFirst()
                .get();
        Assertions.assertEquals(AgentStep.WARN, step.state());
        Assertions.assertEquals(true, step.result().get("kept"));
    }

    @Test
    public void testQueryFormatted() {
        String config = HTTP_CONFIG.replace("parallelism = 2", "parallelism = 1")
                .replace("sink {\n  Console {\n    plugin_input = \"t\"",
                        "transform {\n  Sql {\n    plugin_input = \"t\"\n    plugin_output = \"rows\"\n"
                                + "    query = \"select id, id * 2 AS double_id, id + 1 AS next_id, cast(id AS bigint) "
                                + "AS big_id from t where id > 0\"\n  }\n}\n"
                                + "sink {\n  Console {\n    plugin_input = \"rows\"");
        ScriptedModel model = new ScriptedModel();
        model.replies.add(AiMessage.from("```hocon\n" + config + "\n```\nReads the orders."));
        RecordingListener listener = new RecordingListener();
        tunedAgent(model).chat(new SeatunnelChatRequest(List.of(), "sync the orders api", "", Map.of()), listener,
                () -> false);

        String script = listener.proposal.script();
        Assertions.assertTrue(script.contains("    query = \"\"\"\n      SELECT\n        id,\n"), script);
        Assertions.assertTrue(script.contains("      FROM t\n      WHERE id > 0\n    \"\"\"\n"), script);
        Assertions.assertTrue(listener.proposal.valid(), listener.proposal.localValidation().describe());
    }

    @Test
    public void testKeepConsumerGroupOfTheScript() {
        org.apache.dolphinscheduler.ai.connection.SeatunnelConnection kafka =
                new org.apache.dolphinscheduler.ai.connection.SeatunnelConnection("kafka_mt", "MT",
                        org.apache.dolphinscheduler.ai.connection.ConnectionType.KAFKA,
                        java.util.Map.of("bootstrap_servers", "k1:9096", "consumer_group_prefix", "cg-sn-datalake-"),
                        java.util.Map.of());
        org.apache.dolphinscheduler.ai.connection.ConnectionSelection selection =
                new org.apache.dolphinscheduler.ai.connection.ConnectionSelection(
                        org.apache.dolphinscheduler.ai.connection.ConnectionType.Role.SOURCE, kafka,
                        java.util.List.of("mt4_trade_record"), null, null, null, java.util.List.of(),
                        "cg-sn-datalake-mt4_trade_record-ds1874");
        String script = "source {\n  Kafka {\n    bootstrap.servers = \"k1:9096\"\n"
                + "    consumer.group = \"cg-sn-datalake-ds-1874-1229\"\n"
                + "    kafka.config = { sasl.jaas.config = \"x password=\\\"${stconn.kafka_mt.sasl_password}\\\";\" }\n"
                + "  }\n}\nsink { Console {} }";
        // the job keeps the group of its offsets
        Assertions.assertEquals("cg-sn-datalake-ds-1874-1229", SeatunnelConfigAgent
                .keepConsumerGroups(java.util.List.of(selection), script).get(0).consumerGroup());
        // a group which is not authorized, another cluster, no script: the group of the task
        Assertions.assertEquals("cg-sn-datalake-mt4_trade_record-ds1874", SeatunnelConfigAgent
                .keepConsumerGroups(java.util.List.of(selection), script.replace("cg-sn-datalake-ds-1874-1229",
                        "other-group"))
                .get(0).consumerGroup());
        Assertions.assertEquals("cg-sn-datalake-mt4_trade_record-ds1874", SeatunnelConfigAgent
                .keepConsumerGroups(java.util.List.of(selection), script.replace("k1:9096", "k2:9096")
                        .replace("stconn.kafka_mt", "stconn.other"))
                .get(0).consumerGroup());
        Assertions.assertEquals("cg-sn-datalake-mt4_trade_record-ds1874", SeatunnelConfigAgent
                .keepConsumerGroups(java.util.List.of(selection), "").get(0).consumerGroup());
    }
}
