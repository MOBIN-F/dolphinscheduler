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

package org.apache.dolphinscheduler.ai.connection;

import org.apache.dolphinscheduler.ai.connection.ConnectionType.Role;
import org.apache.dolphinscheduler.ai.seatunnel.agent.JsonFieldInferrer;
import org.apache.dolphinscheduler.ai.seatunnel.metadata.ConnectorMetadataRepository;
import org.apache.dolphinscheduler.ai.seatunnel.validation.HoconValidator;
import org.apache.dolphinscheduler.ai.seatunnel.validation.ValidationIssue;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Properties;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import com.fasterxml.jackson.databind.ObjectMapper;

public class ConnectionSelectionTest {

    private static final String MASK = "******";

    @Test
    public void testKafkaSaslSslOptions() {
        SeatunnelConnection kafka = new SeatunnelConnection("kafka_prod", "Kafka prod", ConnectionType.KAFKA,
                Map.of("bootstrap_servers", "b1:9093,b2:9093", "security_protocol", "SASL_SSL",
                        "sasl_mechanism", "SCRAM-SHA-512", "sasl_username", "etl"),
                Map.of("sasl_password", MASK, "ssl_ca_pem", MASK));
        ConnectionSelection selection = new ConnectionSelection(Role.SOURCE, kafka, List.of("orders", "refunds"),
                null, null, null, List.of());
        String prompt = selection.toPrompt();
        Assertions.assertTrue(prompt.contains("Kafka {"), prompt);
        Assertions.assertTrue(prompt.contains("bootstrap.servers = \"b1:9093,b2:9093\""), prompt);
        Assertions.assertTrue(prompt.contains("topic = \"orders,refunds\""), prompt);
        Assertions.assertTrue(prompt.contains("sasl.jaas.config = \"org.apache.kafka.common.security.scram."
                + "ScramLoginModule required username=\\\"etl\\\" password=\\\"${stconn.kafka_prod.sasl_password}"
                + "\\\";\""), prompt);
        Assertions.assertTrue(prompt.contains("ssl.truststore.certificates = \"${stconn.kafka_prod.ssl_ca_pem}\""),
                prompt);
        Assertions.assertFalse(prompt.contains(MASK), prompt);
        // No client certificate configured
        Assertions.assertFalse(prompt.contains("ssl.keystore"), prompt);
    }

    @Test
    public void testJdbcSinkWithNewTableIsValid() {
        SeatunnelConnection pg = new SeatunnelConnection("pg_dw", "PG dw", ConnectionType.POSTGRESQL,
                Map.of("host", "pg", "port", "5432", "database", "dw", "username", "etl"), Map.of("password", MASK));
        ConnectionSelection selection = new ConnectionSelection(Role.SINK, pg, List.of(), "public.orders", null,
                null, List.of());
        String prompt = selection.toPrompt();
        Assertions.assertTrue(prompt.contains("url = \"jdbc:postgresql://pg:5432/dw?reWriteBatchedInserts=true\""),
                prompt);
        Assertions.assertTrue(prompt.contains("password = \"${stconn.pg_dw.password}\""), prompt);
        Assertions.assertTrue(prompt.contains("CREATE_SCHEMA_WHEN_NOT_EXIST"), prompt);
        Assertions.assertFalse(prompt.contains("The target table exists"), prompt);

        // An existing table decides the columns and their types
        ConnectionSelection existing = new ConnectionSelection(Role.SINK, pg, List.of("public.orders"), null, null,
                null, List.of(new ObjectDescription("public.orders", "table", List.of(
                        new DescribedField("id", "int4", false, true, "", ""),
                        new DescribedField("flag", "int4", false, false, "", "", true)), null, "", List.of())));
        String existingPrompt = existing.toPrompt();
        Assertions.assertTrue(existingPrompt.contains("The target table exists"), existingPrompt);
        Assertions.assertTrue(existingPrompt.contains("never schema_save_mode = \"RECREATE_SCHEMA\""), existingPrompt);
        Assertions.assertTrue(existingPrompt.contains("- id: int4 (schema type \"int\"), primary key, not null"),
                existingPrompt);
        Assertions.assertTrue(existingPrompt.contains("- flag: int4 (schema type \"int\"), not null, has default"),
                existingPrompt);

        // The rendered block passes the local validation once the job options are added
        String config = "env { job.mode = \"BATCH\" }\n"
                + "source { FakeSource { plugin_output = \"t\", schema = { fields { id = \"bigint\" } } } }\n"
                + "sink { Jdbc {\n" + String.join("\n", selection.options()) + "\n"
                + "plugin_input = \"t\"\ngenerate_sink_sql = true\ndatabase = \"dw\"\ntable = \"public.orders\"\n} }";
        ConnectorMetadataRepository repository = ConnectorMetadataRepository.load("", "2.3.13");
        Assertions.assertTrue(new HoconValidator(repository).validate(config).valid(),
                new HoconValidator(repository).validate(config).describe());
    }

    @Test
    public void testMysqlDatabaseFromTheTable() {
        SeatunnelConnection mysql = new SeatunnelConnection("mysql_shop", "MySQL", ConnectionType.MYSQL,
                Map.of("host", "m", "port", "3306", "username", "u", "jdbc_params", "useSSL=false"),
                Map.of("password", MASK));
        String prompt = new ConnectionSelection(Role.SOURCE, mysql, List.of("shop.orders"), null, null, null,
                List.of(new ObjectDescription("shop.orders", "table", List.of(
                        new DescribedField("id", "BIGINT", false, true, "", ""),
                        new DescribedField("amount", "DECIMAL(10,2)", true, false, "", "order amount")),
                        null, "", List.of("raw"))))
                                .toPrompt();
        Assertions.assertTrue(prompt.contains("url = \"jdbc:mysql://m:3306/shop?useSSL=false&useCursorFetch=true"
                + "&zeroDateTimeBehavior=convertToNull\""), prompt);
        Assertions.assertTrue(prompt.contains("fetch_size = 10000"), prompt);
        Assertions.assertTrue(prompt.contains("- id: BIGINT (schema type \"bigint\"), primary key"), prompt);
        Assertions.assertTrue(
                prompt.contains("- amount: DECIMAL(10,2) (schema type \"decimal(10, 2)\"), nullable, order amount"),
                prompt);
        // The raw samples are not in the prompt
        Assertions.assertFalse(prompt.contains("raw"), prompt);
    }

    @Test
    public void testHttpAndS3Options() {
        SeatunnelConnection http = new SeatunnelConnection("api", "API", ConnectionType.HTTP,
                Map.of("base_url", "https://api.example.com/", "auth_type", "BASIC", "basic_username", "u",
                        "headers", "X-Tenant: shop\nbad line"),
                Map.of("basic_password", MASK));
        String httpPrompt = new ConnectionSelection(Role.SOURCE, http, List.of("/v1/orders"), null, null, null,
                List.of()).toPrompt();
        Assertions.assertTrue(httpPrompt.contains("url = \"https://api.example.com/v1/orders\""), httpPrompt);
        Assertions.assertTrue(httpPrompt.contains("Authorization = \"Basic ${stconn.api.basic_auth}\""), httpPrompt);
        Assertions.assertTrue(httpPrompt.contains("\"X-Tenant\" = \"shop\""), httpPrompt);

        SeatunnelConnection s3 = new SeatunnelConnection("lake", "Lake", ConnectionType.S3,
                Map.of("region", "us-east-1", "bucket", "my-lake", "auth_type", "INSTANCE_ROLE"), Map.of());
        String s3Prompt = new ConnectionSelection(Role.SINK, s3, List.of(), null, "warehouse/orders", "PARQUET",
                List.of()).toPrompt();
        Assertions.assertTrue(s3Prompt.contains("bucket = \"s3a://my-lake\""), s3Prompt);
        Assertions.assertTrue(s3Prompt.contains("path = \"/warehouse/orders\""), s3Prompt);
        Assertions.assertTrue(s3Prompt.contains("fs.s3a.endpoint = \"s3.us-east-1.amazonaws.com\""), s3Prompt);
        Assertions.assertTrue(s3Prompt.contains("InstanceProfileCredentialsProvider"), s3Prompt);
        Assertions.assertTrue(s3Prompt.contains("file_format_type = \"parquet\""), s3Prompt);
        Assertions.assertFalse(s3Prompt.contains("secret_key"), s3Prompt);
    }

    @Test
    public void testKafkaClientProperties() {
        SeatunnelConnection kafka = new SeatunnelConnection("k", "K", ConnectionType.KAFKA,
                Map.of("bootstrap_servers", "b:9093", "security_protocol", "SSL"),
                Map.of("ssl_ca_pem", "CA", "ssl_cert_pem", "CERT", "ssl_key_pem", "KEY"));
        Properties properties = new KafkaConnectionBrowser(Duration.ofSeconds(5)).properties(kafka);
        Assertions.assertEquals("SSL", properties.get("security.protocol"));
        Assertions.assertEquals("PEM", properties.get("ssl.truststore.type"));
        Assertions.assertEquals("CA", properties.get("ssl.truststore.certificates"));
        Assertions.assertEquals("CERT", properties.get("ssl.keystore.certificate.chain"));
        Assertions.assertNull(properties.get("sasl.jaas.config"));
    }

    private static SeatunnelConnection kafkaWithPrefix(String prefix) {
        return new SeatunnelConnection("kafka_dev", "Kafka dev", ConnectionType.KAFKA,
                Map.of("bootstrap_servers", "b:9093", "security_protocol", "PLAINTEXT", "consumer_group_prefix",
                        prefix),
                Map.of());
    }

    @Test
    public void testConsumerGroupNames() {
        Assertions.assertEquals("team-a-ds-123", KafkaConsumerGroups.ofTask("team-a", 123L));
        Assertions.assertEquals("team-a-ds-123", KafkaConsumerGroups.ofTask("team-a-", 123L));
        // Without a prefix the task has its own group as well
        Assertions.assertEquals("ds_seatunnel_123", KafkaConsumerGroups.ofTask("", 123L));
        Assertions.assertEquals("team.a.ds-123", KafkaConsumerGroups.ofTask("team.a.", 123L));
        Assertions.assertTrue(KafkaConsumerGroups.isValid("team-a", "team-a-orders"));
        Assertions.assertFalse(KafkaConsumerGroups.isValid("team-a", "team-a"));
        Assertions.assertFalse(KafkaConsumerGroups.isValid("team-a", "team-a-"));
        Assertions.assertFalse(KafkaConsumerGroups.isValid("team-a", "other-orders"));
        Assertions.assertFalse(KafkaConsumerGroups.isValid("team-a", null));
    }

    @Test
    public void testConsumerGroupRenderedAndChecked() {
        ConnectionSelection source = new ConnectionSelection(Role.SOURCE, kafkaWithPrefix("team-a"),
                List.of("orders"), null, null, null, List.of(), "team-a-ds-123");
        String prompt = source.toPrompt();
        Assertions.assertTrue(prompt.contains("consumer.group = \"team-a-ds-123\""), prompt);
        Assertions.assertTrue(prompt.contains("use exactly \"team-a-ds-123\""), prompt);

        String block = "source { Kafka { bootstrap.servers = \"b:9093\", topic = \"orders\", %s } }\n"
                + "sink { Console {} }";
        List<ConnectionSelection> selections = List.of(source);
        Assertions.assertTrue(ConnectionConfigChecker.check(String.format(block,
                "consumer.group = \"team-a-ds-123\""), selections).isEmpty());
        // Missing, the prefix alone, another prefix
        Assertions.assertTrue(ConnectionConfigChecker.check(String.format(block, ""), selections).get(0)
                .message().contains("consumer.group is required"));
        Assertions.assertTrue(ConnectionConfigChecker.check(String.format(block, "consumer.group = \"team-a\""),
                selections).get(0).message().contains("not the prefix alone"));
        Assertions.assertEquals(ValidationIssue.Level.ERROR, ConnectionConfigChecker.check(String.format(block,
                "consumer.group = \"other-x\""), selections).get(0).level());
        // Another suffix is authorized but the job would lose the offsets of the group of the task
        Assertions.assertEquals(ValidationIssue.Level.ERROR, ConnectionConfigChecker.check(String.format(block,
                "consumer.group = \"team-a-other\""), selections).get(0).level());
        // Another Kafka cluster in the config is not checked
        Assertions.assertTrue(ConnectionConfigChecker.check("source { Kafka { bootstrap.servers = \"x:9092\" } }",
                selections).isEmpty());

        // Without the task code, the LLM adds a suffix and the prefix alone is still rejected
        ConnectionSelection external = new ConnectionSelection(Role.SOURCE, kafkaWithPrefix("team-a"),
                List.of("orders"), null, null, null, List.of());
        Assertions.assertFalse(external.toPrompt().contains("consumer.group ="), external.toPrompt());
        Assertions.assertTrue(external.toPrompt().contains("never the prefix alone"), external.toPrompt());
        Assertions.assertTrue(ConnectionConfigChecker.check(String.format(block, "consumer.group = \"team-a-x\""),
                List.of(external)).isEmpty());
        // No prefix: nothing is required
        ConnectionSelection open = new ConnectionSelection(Role.SOURCE, kafkaWithPrefix(""), List.of("orders"), null,
                null, null, List.of());
        Assertions.assertTrue(ConnectionConfigChecker.check(String.format(block, ""), List.of(open)).isEmpty());
        // A start other than the group offsets is repeated by the retries: a warning, with or without a prefix
        List<ValidationIssue> latest = ConnectionConfigChecker.check(String.format(block,
                "start_mode = \"latest\""), List.of(open));
        Assertions.assertEquals(1, latest.size());
        Assertions.assertEquals(ValidationIssue.Level.WARNING, latest.get(0).level());
        Assertions.assertTrue(latest.get(0).message().contains("消费起点"), latest.get(0).message());
        Assertions.assertTrue(ConnectionConfigChecker.check(String.format(block, "start_mode = \"group_offsets\""),
                List.of(open)).isEmpty());
        Assertions.assertTrue(source.toPrompt().contains("Always start_mode = \"group_offsets\""), source.toPrompt());
    }

    @Test
    public void testSampleConsumerGroup() {
        Properties properties = new KafkaConnectionBrowser(Duration.ofSeconds(5)).properties(kafkaWithPrefix("team-a"));
        // The admin client has no group, the consumer adds it when sampling
        Assertions.assertNull(properties.get("group.id"));
        Assertions.assertEquals("team-a-dolphinscheduler-ai-sample",
                KafkaConsumerGroups.join("team-a", KafkaConsumerGroups.SAMPLE_SUFFIX));
    }

    @Test
    public void testKafkaErrorsExplained() {
        KafkaConnectionBrowser browser = new KafkaConnectionBrowser(Duration.ofSeconds(10));
        SeatunnelConnection plain = new SeatunnelConnection("k", "K", ConnectionType.KAFKA,
                Map.of("bootstrap_servers", "kafka-1.example.com:9093", "security_protocol", "SASL_PLAINTEXT"),
                Map.of());
        String timeout = browser.explain(new java.util.concurrent.ExecutionException(
                new org.apache.kafka.common.errors.TimeoutException("Timed out")), plain, "orders");
        Assertions.assertTrue(timeout.contains("within 10s") && timeout.contains("SASL_SSL"), timeout);
        Assertions.assertTrue(browser.explain(new org.apache.kafka.common.errors.TopicAuthorizationException(
                "denied"), plain, "orders").contains("No permission to read the topic orders"));
        Assertions.assertTrue(browser.explain(new org.apache.kafka.common.errors.GroupAuthorizationException(
                "denied"), plain, "orders").contains("consumer group prefix"));
        Assertions.assertTrue(browser.explain(new org.apache.kafka.common.errors.SaslAuthenticationException(
                "bad"), plain, null).contains("username and password"));
        Assertions.assertTrue(browser.explain(new IllegalArgumentException("Topic orders not found"), plain,
                "orders").contains("not found"));
    }

    @Test
    public void testSensitiveFieldsHiddenFromTheLlm() throws Exception {
        JsonFieldInferrer.RecordSchema schema = JsonFieldInferrer.records(new ObjectMapper().readTree(
                "[{\"id\":1,\"age\":35,\"phone\":\"13812345678\",\"contact\":\"amy@example.com\","
                        + "\"status\":\"PAID\"}]"));
        String prompt = new ObjectDescription("users", "json", schema.fields(), null, "", List.of()).toPrompt();
        Assertions.assertTrue(prompt.contains("- age: int, sensitive, value hidden"), prompt);
        Assertions.assertTrue(prompt.contains("- phone: string, sensitive, mobile number"), prompt);
        Assertions.assertTrue(prompt.contains("- contact: string, sensitive, email address"), prompt);
        Assertions.assertTrue(prompt.contains("sample: \"PAID\""), prompt);
        for (String value : List.of("35", "13812345678", "amy@example.com")) {
            Assertions.assertFalse(prompt.contains(value), value + " in " + prompt);
        }
    }

    @Test
    public void testFieldActivation() {
        ConnectionField password = ConnectionType.KAFKA.field("sasl_password").orElseThrow();
        Assertions.assertFalse(password.isActive(Map.of("security_protocol", "PLAINTEXT")));
        Assertions.assertTrue(password.isActive(Map.of("security_protocol", "SASL_SSL")));
        Assertions.assertTrue(ConnectionType.KAFKA.field("bootstrap_servers").orElseThrow().isActive(Map.of()));
    }

    @Test
    public void testRecordsOfMessages() throws Exception {
        ObjectMapper mapper = new ObjectMapper();
        JsonFieldInferrer.RecordSchema messages = JsonFieldInferrer.records(mapper.readTree(
                "[{\"id\":1,\"user\":{\"name\":\"a\"}},{\"id\":2,\"user\":{\"name\":\"b\"},\"tag\":\"x\"}]"));
        Assertions.assertEquals("$", messages.recordPath());
        Assertions.assertEquals(List.of("id", "user", "user.name", "tag"),
                messages.fields().stream().map(DescribedField::name).collect(java.util.stream.Collectors.toList()));
        Assertions.assertTrue(messages.fields().get(3).nullable());
        JsonFieldInferrer.RecordSchema nested = JsonFieldInferrer.records(mapper.readTree(
                "{\"code\":0,\"data\":{\"list\":[{\"id\":1},{\"id\":2}]}}"));
        Assertions.assertEquals("$.data.list", nested.recordPath());
        Assertions.assertEquals("id", nested.fields().get(0).name());
        JsonFieldInferrer.RecordSchema single = JsonFieldInferrer.records(mapper.readTree("{\"a\":1}"));
        Assertions.assertNull(single.recordPath());
        Assertions.assertEquals("a", single.fields().get(0).name());
    }

    @Test
    public void testWebSocketBlocks() {
        String subscription = "{\"method\":\"SUBSCRIBE\",\"params\":[\"btcusdt@trade\"],\"id\":1}";
        SeatunnelConnection plain = new SeatunnelConnection("binance", "Binance", ConnectionType.WEBSOCKET,
                Map.of("url", "wss://data-stream.binance.vision/ws", "auth_type", "NONE", "headers", "X-App: ds"),
                Map.of());
        String block = new ConnectionSelection(Role.SOURCE, plain, List.of(subscription), null, null, null,
                List.of()).toPrompt();
        Assertions.assertTrue(block.contains("WebSocket {"), block);
        Assertions.assertTrue(block.contains("url = \"wss://data-stream.binance.vision/ws\""), block);
        Assertions.assertTrue(block.contains("\"X-App\" = \"ds\""), block);
        Assertions.assertTrue(block.contains("open_messages = [\"{\\\"method\\\":\\\"SUBSCRIBE\\\""), block);
        Assertions.assertTrue(block.contains("format = \"json\""), block);
        Assertions.assertTrue(block.contains("max_records or read_timeout_ms"), block);

        SeatunnelConnection message = new SeatunnelConnection("ws_auth", "WS", ConnectionType.WEBSOCKET,
                Map.of("url", "wss://ws.example.com/feed", "auth_type", "MESSAGE", "format", "TEXT"),
                Map.of("auth_message", MASK));
        String auth = new ConnectionSelection(Role.SOURCE, message, List.of("sub-a", "sub-b"), null, null, null,
                List.of()).toPrompt();
        Assertions.assertTrue(auth.contains(
                "open_messages = [\"${stconn.ws_auth.auth_message}\", \"sub-a\", \"sub-b\"]"), auth);
        Assertions.assertTrue(auth.contains("format = \"text\""), auth);
        Assertions.assertFalse(auth.contains("headers {"), auth);

        SeatunnelConnection bearer = new SeatunnelConnection("ws_bearer", "WS", ConnectionType.WEBSOCKET,
                Map.of("url", "wss://ws.example.com/feed", "auth_type", "BEARER"), Map.of("token", MASK));
        Assertions.assertTrue(new ConnectionSelection(Role.SOURCE, bearer, List.of(), null, null, null, List.of())
                .toPrompt().contains("Authorization = \"Bearer ${stconn.ws_bearer.token}\""));
        SeatunnelConnection header = new SeatunnelConnection("ws_key", "WS", ConnectionType.WEBSOCKET,
                Map.of("url", "wss://ws.example.com/feed", "auth_type", "HEADER", "header_name", "X-API-KEY"),
                Map.of("header_value", MASK));
        String headerBlock = new ConnectionSelection(Role.SOURCE, header, List.of(), null, null, null, List.of())
                .toPrompt();
        Assertions.assertTrue(headerBlock.contains("\"X-API-KEY\" = \"${stconn.ws_key.header_value}\""),
                headerBlock);
        Assertions.assertFalse(headerBlock.contains("open_messages = ["), headerBlock);
    }

    @Test
    public void testDatabricksBlocks() {
        SeatunnelConnection token = new SeatunnelConnection("dbx", "Databricks", ConnectionType.DATABRICKS,
                Map.of("host", "dbc-1234.cloud.databricks.com", "http_path", "/sql/1.0/warehouses/abc",
                        "catalog", "main", "schema", "ods", "auth_type", "TOKEN"),
                Map.of("token", MASK));
        String sink = new ConnectionSelection(Role.SINK, token, List.of("ods.orders"), null, null, null, List.of())
                .toPrompt();
        Assertions.assertTrue(sink.contains("Jdbc {"), sink);
        Assertions.assertTrue(sink.contains("url = \"jdbc:databricks://dbc-1234.cloud.databricks.com:443/default;"
                + "transportMode=http;ssl=1;httpPath=/sql/1.0/warehouses/abc;ConnCatalog=main;ConnSchema=ods;"
                + "AuthMech=3;UID=token;PWD=${stconn.dbx.token}\""), sink);
        Assertions.assertTrue(sink.contains("driver = \"com.databricks.client.jdbc.Driver\""), sink);
        Assertions.assertTrue(sink.contains("database = \"main\""), sink);
        Assertions.assertTrue(sink.contains("table = \"ods.orders\""), sink);
        Assertions.assertTrue(sink.contains("generate_sink_sql = true"), sink);
        Assertions.assertTrue(sink.contains("never use schema_save_mode"), sink);
        Assertions.assertFalse(sink.contains(MASK), sink);
        // A new table is not created by the job
        String newTable = new ConnectionSelection(Role.SINK, token, List.of(), "ods.events", null, null, List.of())
                .toPrompt();
        Assertions.assertTrue(newTable.contains("give the user the CREATE TABLE statement"), newTable);
        Assertions.assertFalse(newTable.contains("CREATE_SCHEMA_WHEN_NOT_EXIST"), newTable);
        Assertions.assertFalse(ConnectionType.DATABRICKS.autoCreateTable());
        Assertions.assertTrue(ConnectionType.MYSQL.autoCreateTable());

        SeatunnelConnection oauth = new SeatunnelConnection("dbx_sp", "Databricks SP", ConnectionType.DATABRICKS,
                Map.of("host", "adb-1.azuredatabricks.net", "port", "443", "http_path", "/sql/1.0/warehouses/x",
                        "catalog", "dw", "auth_type", "OAUTH_M2M", "client_id", "c-1", "jdbc_params",
                        ";UseNativeQuery=1"),
                Map.of("client_secret", MASK));
        String source = new ConnectionSelection(Role.SOURCE, oauth, List.of("default.users"), null, null, null,
                List.of()).toPrompt();
        Assertions.assertTrue(source.contains("AuthMech=11;Auth_Flow=1;OAuth2ClientId=c-1;"
                + "OAuth2Secret=${stconn.dbx_sp.client_secret};UseNativeQuery=1"), source);
        // the generic JDBC dialect drops the schema of a table_path: a query with the three-part name
        Assertions.assertTrue(source.contains("query = \"SELECT * FROM dw.default.users\""), source);
        Assertions.assertFalse(source.contains("table_path ="), source);
        Assertions.assertTrue(source.contains("read with `query` and the three-part name `dw.default.users`"),
                source);
    }

    @Test
    public void testTunedConnectorBlocks() {
        SeatunnelConnection kafka = new SeatunnelConnection("k", "Kafka", ConnectionType.KAFKA,
                Map.of("bootstrap_servers", "k1:9092", "security_protocol", "PLAINTEXT"), Map.of());
        String source = new ConnectionSelection(Role.SOURCE, kafka, List.of("orders"), null, null, null,
                List.of(new ObjectDescription("orders", "json", List.of(), null, "", List.of(), null, 3L)),
                "ds_seatunnel_7").toPrompt();
        Assertions.assertTrue(source.contains("consumer.group = \"ds_seatunnel_7\""), source);
        Assertions.assertTrue(source.contains("start_mode = \"group_offsets\""), source);
        Assertions.assertTrue(source.contains("auto.offset.reset = \"none\""), source);
        Assertions.assertTrue(source.contains("the job fails instead of skipping the messages"), source);
        Assertions.assertTrue(source.contains("the own group of the task"), source);
        Assertions.assertTrue(source.contains("3 partitions"), source);
        // A sink topic has no group and no start
        String sink = new ConnectionSelection(Role.SINK, kafka, List.of("out"), null, null, null, List.of())
                .toPrompt();
        Assertions.assertFalse(sink.contains("start_mode") || sink.contains("kafka.config"), sink);

        SeatunnelConnection mysql = new SeatunnelConnection("m", "MySQL", ConnectionType.MYSQL,
                Map.of("host", "db", "port", "3306", "database", "dw", "username", "u", "jdbc_params",
                        "useSSL=false"),
                Map.of("password", MASK));
        ConnectionSelection table = new ConnectionSelection(Role.SINK, mysql, List.of("dw.orders"), null, null, null,
                List.of(new ObjectDescription("dw.orders", "table", List.of(
                        new DescribedField("id", "INT", false, true, "", "")), null, "", List.of(), 1200L, null)));
        String prompt = table.toPrompt();
        Assertions.assertTrue(prompt.contains("jdbc:mysql://db:3306/dw?useSSL=false&rewriteBatchedStatements=true"),
                prompt);
        Assertions.assertTrue(prompt.contains("set primary_keys = [\"id\"]"), prompt);
        Assertions.assertTrue(prompt.contains("about 1,200 rows"), prompt);
        Assertions.assertEquals(List.of("id"), table.primaryKeys());
        // The source url is not changed
        String read = new ConnectionSelection(Role.SOURCE, mysql, List.of("dw.orders"), null, null, null, List.of())
                .toPrompt();
        Assertions.assertFalse(read.contains("rewriteBatchedStatements"), read);
    }

    @Test
    public void testTunedJdbcParams() {
        Assertions.assertEquals("useCursorFetch=true&zeroDateTimeBehavior=convertToNull",
                ConnectionSelection.tunedJdbcParams(ConnectionType.MYSQL, Role.SOURCE, ""));
        Assertions.assertEquals("rewriteBatchedStatements=true",
                ConnectionSelection.tunedJdbcParams(ConnectionType.MYSQL, Role.SINK, null));
        Assertions.assertEquals("ssl=true&reWriteBatchedInserts=true",
                ConnectionSelection.tunedJdbcParams(ConnectionType.POSTGRESQL, Role.SINK, "ssl=true"));
        Assertions.assertEquals("",
                ConnectionSelection.tunedJdbcParams(ConnectionType.POSTGRESQL, Role.SOURCE, ""));
        // The values of the user are kept, whatever the case of the key, the time zone is never added
        Assertions.assertEquals("serverTimezone=Asia/Shanghai&USECURSORFETCH=false&zeroDateTimeBehavior=convertToNull",
                ConnectionSelection.tunedJdbcParams(ConnectionType.MYSQL, Role.SOURCE,
                        "serverTimezone=Asia/Shanghai&USECURSORFETCH=false"));
        Assertions.assertEquals("useSSL=false&rewriteBatchedStatements=false",
                ConnectionSelection.tunedJdbcParams(ConnectionType.MYSQL, Role.SINK,
                        "?useSSL=false&rewriteBatchedStatements=false&"));
    }

    @Test
    public void testSourceKeyFields() {
        SeatunnelConnection kafka = new SeatunnelConnection("k", "Kafka", ConnectionType.KAFKA,
                Map.of("bootstrap_servers", "k1:9092", "security_protocol", "PLAINTEXT"), Map.of());
        ConnectionSelection source = new ConnectionSelection(Role.SOURCE, kafka, List.of("orders"), null, null, null,
                List.of(new ObjectDescription("orders", "json", List.of(
                        new DescribedField("order_id", "string", false, true, "", ""),
                        new DescribedField("amount", "double", true, false, "", "")), null, "", List.of())));
        Assertions.assertEquals(List.of("order_id"), source.keyFields());
        String prompt = source.toPrompt();
        Assertions.assertTrue(prompt.contains("The key of the source rows is [order_id]"), prompt);
        Assertions.assertTrue(prompt.contains("primaryKey { name = \"pk\", columnNames = [\"order_id\"] }"), prompt);
        Assertions.assertTrue(prompt.contains("- order_id: string, primary key"), prompt);
        // Without a key, and on the sink side, nothing is said
        ConnectionSelection plain = new ConnectionSelection(Role.SOURCE, kafka, List.of("orders"), null, null, null,
                List.of(new ObjectDescription("orders", "json", List.of(
                        new DescribedField("amount", "double", true, false, "", "")), null, "", List.of())));
        Assertions.assertFalse(plain.toPrompt().contains("The key of the source rows"));
        Assertions.assertEquals(List.of(), new ConnectionSelection(Role.SINK, kafka, List.of("out"), null, null, null,
                source.descriptions()).keyFields());

        // The primary key of the schema passes the local validation
        String config = "env { job.mode = \"BATCH\" }\n"
                + "source { Kafka { bootstrap.servers = \"k1:9092\", topic = \"orders\", plugin_output = \"t\",\n"
                + "schema { fields { order_id = string, amount = double }\n"
                + "primaryKey { name = \"pk\", columnNames = [order_id] } } } }\n"
                + "sink { Console { plugin_input = \"t\" } }";
        ConnectorMetadataRepository repository = ConnectorMetadataRepository.load("", "2.3.13");
        Assertions.assertTrue(new HoconValidator(repository).validate(config).valid(),
                new HoconValidator(repository).validate(config).describe());
        // The columns with a length as well
        String columns = config.replace("fields { order_id = string, amount = double }",
                "columns = [{ name = order_id, type = string, columnLength = 255, nullable = false }, "
                        + "{ name = amount, type = double }]");
        Assertions.assertTrue(new HoconValidator(repository).validate(columns).valid(),
                new HoconValidator(repository).validate(columns).describe());
        Assertions.assertTrue(prompt.contains("columnLength = 255"), prompt);
    }

    private static final SeatunnelConnection CDC_MYSQL = new SeatunnelConnection("shop", "Shop", ConnectionType.MYSQL,
            Map.of("host", "m", "port", "3306", "database", "shop", "username", "cdc", "jdbc_params",
                    "useSSL=false&serverTimezone=UTC"),
            Map.of("password", MASK));

    @Test
    public void testMysqlCdcBlock() {
        ConnectionSelection initial = new ConnectionSelection(Role.SOURCE, CDC_MYSQL, List.of("shop.orders",
                "shop.users"), null, null, null, List.of(), null,
                new CdcSource(CdcSource.Mode.INITIAL, 7L, "Asia/Shanghai"));
        Assertions.assertEquals("MySQL-CDC", initial.connector());
        String prompt = initial.toPrompt();
        Assertions.assertTrue(
                prompt.contains("base-url = \"jdbc:mysql://m:3306/shop?useSSL=false&serverTimezone=UTC\""),
                prompt);
        Assertions.assertTrue(prompt.contains("database-names = [\"shop\"]"), prompt);
        Assertions.assertTrue(prompt.contains("table-names = [\"shop.orders\", \"shop.users\"]"), prompt);
        Assertions.assertTrue(prompt.contains("startup.mode = \"initial\""), prompt);
        Assertions.assertTrue(prompt.contains("server-id = \"100112-100127\""), prompt);
        // The time zone of the platform, not the serverTimezone of the connection
        Assertions.assertTrue(prompt.contains("server-time-zone = \"Asia/Shanghai\""), prompt);
        Assertions.assertTrue(prompt.contains("password = \"${stconn.shop.password}\""), prompt);
        Assertions.assertTrue(prompt.contains("job.mode = \"STREAMING\""), prompt);
        Assertions.assertFalse(prompt.contains("fetch_size") || prompt.contains("useCursorFetch"), prompt);

        String incremental = new ConnectionSelection(Role.SOURCE, CDC_MYSQL, List.of("shop.orders"), null, null,
                null, List.of(), null, new CdcSource(CdcSource.Mode.INCREMENTAL, null, "Asia/Shanghai")).toPrompt();
        Assertions.assertTrue(incremental.contains("startup.mode = \"latest\""), incremental);
        // Without the task, the LLM writes a unique server-id
        Assertions.assertFalse(incremental.contains("server-id ="), incremental);

        // The existing rows only: a Jdbc batch job
        ConnectionSelection snapshot = new ConnectionSelection(Role.SOURCE, CDC_MYSQL, List.of("shop.orders"), null,
                null, null, List.of(), null, new CdcSource(CdcSource.Mode.SNAPSHOT, 7L, "Asia/Shanghai"));
        Assertions.assertEquals("Jdbc", snapshot.connector());
        Assertions.assertTrue(snapshot.toPrompt().contains("a BATCH job reading the tables"), snapshot.toPrompt());
        // Not for a sink nor another type
        Assertions.assertNull(new ConnectionSelection(Role.SINK, CDC_MYSQL, List.of("shop.orders"), null, null, null,
                List.of(), null, new CdcSource(CdcSource.Mode.INITIAL, 7L, "Asia/Shanghai")).cdc());
    }

    @Test
    public void testPostgresCdcBlock() {
        SeatunnelConnection pg = new SeatunnelConnection("pg", "PG", ConnectionType.POSTGRESQL,
                Map.of("host", "pg", "port", "5432", "database", "dw", "username", "cdc"), Map.of("password", MASK));
        ConnectionSelection source = new ConnectionSelection(Role.SOURCE, pg, List.of("public.orders"), null, null,
                null, List.of(), null, new CdcSource(CdcSource.Mode.INITIAL, 7L, "Asia/Shanghai"));
        Assertions.assertEquals("Postgres-CDC", source.connector());
        String prompt = source.toPrompt();
        Assertions.assertTrue(prompt.contains("base-url = \"jdbc:postgresql://pg:5432/dw\""), prompt);
        Assertions.assertTrue(prompt.contains("table-names = [\"dw.public.orders\"]"), prompt);
        Assertions.assertTrue(prompt.contains("slot.name = \"ds_seatunnel_7\""), prompt);
        Assertions.assertTrue(prompt.contains("decoding.plugin.name = \"pgoutput\""), prompt);
        Assertions.assertFalse(prompt.contains("server-time-zone"), prompt);
        // The slot stays when the job stops
        Assertions.assertTrue(prompt.contains("pg_drop_replication_slot('ds_seatunnel_7')"), prompt);
    }

    @Test
    public void testCdcConfigIsValid() {
        ConnectorMetadataRepository repository = ConnectorMetadataRepository.load("", "2.3.13");
        for (CdcSource.Mode mode : List.of(CdcSource.Mode.INITIAL, CdcSource.Mode.INCREMENTAL)) {
            for (SeatunnelConnection connection : List.of(CDC_MYSQL, new SeatunnelConnection("pg", "PG",
                    ConnectionType.POSTGRESQL, Map.of("host", "pg", "port", "5432", "database", "dw", "username", "u"),
                    Map.of("password", MASK)))) {
                ConnectionSelection source = new ConnectionSelection(Role.SOURCE, connection,
                        List.of(connection.type() == ConnectionType.MYSQL ? "shop.orders" : "public.orders"), null,
                        null, null, List.of(), null, new CdcSource(mode, 7L, "Asia/Shanghai"));
                String config = "env { job.mode = \"STREAMING\", checkpoint.interval = 30000 }\n"
                        + "source { " + source.connector() + " {\n" + String.join("\n", source.options())
                        + "\nplugin_output = \"t\"\n} }\nsink { Console { plugin_input = \"t\" } }";
                Assertions.assertTrue(new HoconValidator(repository).validate(config).valid(),
                        config + "\n" + new HoconValidator(repository).validate(config).describe());
            }
        }
    }

    @Test
    public void testCdcIdentity() {
        CdcSource cdc = new CdcSource(CdcSource.Mode.INITIAL, 1_234_567L, "Asia/Shanghai");
        // The task code modulo one million, 16 ids per task
        Assertions.assertEquals("3853072-3853087", cdc.serverIdRange());
        Assertions.assertEquals("ds_seatunnel_1234567", cdc.slotName());
        Assertions.assertEquals(CdcSource.Mode.SNAPSHOT, CdcSource.modeOf("snapshot"));
        Assertions.assertNull(CdcSource.modeOf(""));
        Assertions.assertNull(CdcSource.modeOf("other"));
    }

    @Test
    public void testSchemaChanges() {
        ConnectionSelection source = new ConnectionSelection(Role.SOURCE, CDC_MYSQL, List.of("shop.orders"), null,
                null, null, List.of(), null, new CdcSource(CdcSource.Mode.INITIAL, 7L, "Asia/Shanghai", true));
        Assertions.assertTrue(source.schemaChanges());
        String prompt = source.toPrompt();
        Assertions.assertTrue(prompt.contains("schema-changes.enabled = true"), prompt);
        Assertions.assertTrue(prompt.contains("WITHOUT any transform"), prompt);
        ConnectorMetadataRepository repository = ConnectorMetadataRepository.load("", "2.3.13");
        String config = "env { job.mode = \"STREAMING\", checkpoint.interval = 30000 }\n"
                + "source { MySQL-CDC {\n" + String.join("\n", source.options())
                + "\nplugin_output = \"t\"\n} }\nsink { Console { plugin_input = \"t\" } }";
        Assertions.assertTrue(new HoconValidator(repository).validate(config).valid(),
                new HoconValidator(repository).validate(config).describe());
        // Not for PostgreSQL, the full copy only, nor without the choice
        SeatunnelConnection pg = new SeatunnelConnection("pg", "PG", ConnectionType.POSTGRESQL,
                Map.of("host", "pg", "port", "5432", "database", "dw", "username", "u"), Map.of("password", MASK));
        Assertions.assertFalse(new ConnectionSelection(Role.SOURCE, pg, List.of("public.orders"), null, null, null,
                List.of(), null, new CdcSource(CdcSource.Mode.INITIAL, 7L, "Asia/Shanghai", true)).schemaChanges());
        Assertions.assertFalse(new ConnectionSelection(Role.SOURCE, CDC_MYSQL, List.of("shop.orders"), null, null,
                null, List.of(), null, new CdcSource(CdcSource.Mode.SNAPSHOT, 7L, "Asia/Shanghai", true))
                        .schemaChanges());
        String plain = new ConnectionSelection(Role.SOURCE, CDC_MYSQL, List.of("shop.orders"), null, null, null,
                List.of(), null, new CdcSource(CdcSource.Mode.INITIAL, 7L, "Asia/Shanghai")).toPrompt();
        Assertions.assertFalse(plain.contains("schema-changes"), plain);
    }

    @Test
    public void testIngestionColumnPrompt() {
        SeatunnelConnection mysql = new SeatunnelConnection("dw", "DW", ConnectionType.MYSQL,
                Map.of("host", "db", "port", "3306", "database", "dw", "username", "u"), Map.of("password", "p"));
        String prompt = new ConnectionSelection(Role.SINK, mysql, List.of("dw.orders"), null, null, null,
                List.of(new ObjectDescription("dw.orders", "table", List.of(
                        new DescribedField("id", "BIGINT", false, true, "", ""),
                        new DescribedField("ingestion_datetime", "DATETIME", true, false, "", "")),
                        null, "", List.of()))).toPrompt();
        Assertions.assertTrue(prompt.contains("The table has the column ingestion_datetime, the time of the write"),
                prompt);
        Assertions.assertTrue(prompt.contains("`SELECT *, NOW() AS ingestion_datetime FROM"), prompt);
        String without = new ConnectionSelection(Role.SINK, mysql, List.of("dw.orders"), null, null, null,
                List.of(new ObjectDescription("dw.orders", "table", List.of(
                        new DescribedField("id", "BIGINT", false, true, "", "")), null, "", List.of()))).toPrompt();
        Assertions.assertFalse(without.contains("ingestion_datetime"), without);
    }
}
