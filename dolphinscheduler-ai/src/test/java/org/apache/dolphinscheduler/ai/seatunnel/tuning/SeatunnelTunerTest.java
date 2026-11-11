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

package org.apache.dolphinscheduler.ai.seatunnel.tuning;

import org.apache.dolphinscheduler.ai.connection.CdcSource;
import org.apache.dolphinscheduler.ai.connection.ConnectionSelection;
import org.apache.dolphinscheduler.ai.connection.ConnectionType;
import org.apache.dolphinscheduler.ai.connection.ConnectionType.Role;
import org.apache.dolphinscheduler.ai.connection.DescribedField;
import org.apache.dolphinscheduler.ai.connection.ObjectDescription;
import org.apache.dolphinscheduler.ai.connection.SeatunnelConnection;

import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

public class SeatunnelTunerTest {

    private static final SeatunnelConnection MYSQL = new SeatunnelConnection("dw", "DW", ConnectionType.MYSQL,
            Map.of("host", "db", "port", "3306", "database", "dw", "username", "u"), Map.of("password", "p"));
    private static final SeatunnelConnection KAFKA = new SeatunnelConnection("k", "Kafka", ConnectionType.KAFKA,
            Map.of("bootstrap_servers", "k1:9092", "security_protocol", "PLAINTEXT"), Map.of());

    private final SeatunnelTuner tuner = new SeatunnelTuner(8);

    private static ConnectionSelection sink(boolean primaryKey) {
        return new ConnectionSelection(Role.SINK, MYSQL, List.of("dw.orders"), null, null, null,
                List.of(new ObjectDescription("dw.orders", "table", List.of(
                        new DescribedField("id", "INT", false, primaryKey, "", ""),
                        new DescribedField("note", "VARCHAR(50)", true, false, "", "")), null, "", List.of())));
    }

    private static ConnectionSelection kafka(Long partitions) {
        return new ConnectionSelection(Role.SOURCE, KAFKA, List.of("orders"), null, null, null,
                List.of(new ObjectDescription("orders", "json", List.of(), null, "", List.of(), null, partitions)),
                "ds_seatunnel_42");
    }

    private static ConnectionSelection jdbcSource(long rows) {
        return new ConnectionSelection(Role.SOURCE, MYSQL, List.of("shop.orders"), null, null, null,
                List.of(new ObjectDescription("shop.orders", "table", List.of(), null, "", List.of(), rows, null)));
    }

    private static final String TUNED_KAFKA = "  Kafka {\n    bootstrap.servers = \"k1:9092\"\n    topic = \"orders\"\n"
            + "    consumer.group = \"ds_seatunnel_42\"\n    start_mode = \"group_offsets\"\n"
            + "    kafka.config = { auto.offset.reset = \"latest\" }\n    schema { fields { id = int } }\n  }\n";

    private static final String TUNED_SINK =
            "  Jdbc {\n    url = \"jdbc:mysql://db:3306/dw?rewriteBatchedStatements=true\"\n"
                    + "    password = \"${stconn.dw.password}\"\n    generate_sink_sql = true\n    database = \"dw\"\n"
                    + "    table = \"orders\"\n    primary_keys = [\"id\"]\n  }\n";

    private static final String TUNED_SOURCE_URL =
            "jdbc:mysql://m:3306/shop?useCursorFetch=true&zeroDateTimeBehavior=convertToNull";

    @Test
    public void testJdbcUrlsAndFetchSize() {
        String config = "env { job.mode = \"BATCH\" }\n"
                + "source { Jdbc { url = \"jdbc:mysql://m:3306/shop?useSSL=false\", query = \"select * from t\" } }\n"
                + "sink { Jdbc { url = \"jdbc:postgresql://pg:5432/dw\", generate_sink_sql = true, database = dw, "
                + "table = \"public.t\", batch_size = 5000 } }";
        List<TuningItem> items = tuner.check(config, List.of());
        Assertions.assertEquals(List.of(
                "source.Jdbc url = \"jdbc:mysql://m:3306/shop?useSSL=false&useCursorFetch=true"
                        + "&zeroDateTimeBehavior=convertToNull\"",
                "source.Jdbc fetch_size = 10000",
                "sink.Jdbc url = \"jdbc:postgresql://pg:5432/dw?reWriteBatchedInserts=true\""),
                items.stream().map(item -> item.location() + " " + item.option() + " = " + item.value())
                        .filter(option -> !isJdbcDefault(option)).collect(Collectors.toList()));
        // Without a server cursor the rows are in memory: required
        Assertions.assertTrue(items.get(0).required() && !items.get(1).required() && items.get(2).required());
        // An explicit choice of the user is kept
        String chosen = config.replace("useSSL=false", "useCursorFetch=false&zeroDateTimeBehavior=EXCEPTION")
                .replace("select * from t\"", "select * from t\", fetch_size = 500")
                .replace("pg:5432/dw", "pg:5432/dw?reWriteBatchedInserts=false");
        Assertions.assertEquals(List.of(), options(chosen));
    }

    /**
     * @return the items without the defaults of every Jdbc sink (batch_size of a streaming job, max_retries), which
     *         have their own test
     */
    private List<String> options(String config, ConnectionSelection... selections) {
        return allOptions(config, selections).stream().filter(option -> !isJdbcDefault(option))
                .collect(Collectors.toList());
    }

    private List<String> allOptions(String config, ConnectionSelection... selections) {
        return tuner.check(config, List.of(selections)).stream().map(item -> item.location() + " " + item.option()
                + " = " + item.value()).collect(Collectors.toList());
    }

    private static boolean isJdbcDefault(String option) {
        return option.equals("sink.Jdbc batch_size = 100") || option.equals("sink.Jdbc max_retries = 3");
    }

    @Test
    public void testJdbcSinkDefaults() {
        String streaming =
                "env { job.mode = \"STREAMING\", checkpoint.interval = 30000, checkpoint.timeout = 300000 }\n"
                        + "source { FakeSource { plugin_output = \"t\" } }\n"
                        + "sink { Jdbc { plugin_input = \"t\", url = \"jdbc:postgresql://pg:5432/dw?reWriteBatchedInserts=true\", "
                        + "generate_sink_sql = true, database = dw, table = \"public.t\" } }";
        // a streaming job: small batches, and the batches which fail are written again
        Assertions.assertEquals(List.of("sink.Jdbc batch_size = 100", "sink.Jdbc max_retries = 3"),
                allOptions(streaming).stream().filter(option -> option.startsWith("sink.Jdbc"))
                        .collect(Collectors.toList()));
        // the values of the user are kept
        String chosen = streaming.replace("table = \"public.t\"", "table = \"public.t\", batch_size = 2000, "
                + "max_retries = 0");
        Assertions.assertEquals(List.of(), allOptions(chosen).stream().filter(option -> option.startsWith("sink.Jdbc"))
                .collect(Collectors.toList()));
        // exactly once: max_retries is not an option
        String exactlyOnce = streaming.replace("table = \"public.t\"", "table = \"public.t\", is_exactly_once = true, "
                + "xa_data_source_class_name = \"org.postgresql.xa.PGXADataSource\"");
        Assertions.assertFalse(allOptions(exactlyOnce).contains("sink.Jdbc max_retries = 3"));
        // a batch job: the large batches, max_retries as well
        String batch = streaming.replace("job.mode = \"STREAMING\", checkpoint.interval = 30000, "
                + "checkpoint.timeout = 300000", "job.mode = \"BATCH\"");
        Assertions.assertEquals(List.of("sink.Jdbc batch_size = 5000", "sink.Jdbc max_retries = 3"),
                allOptions(batch).stream().filter(option -> option.startsWith("sink.Jdbc"))
                        .collect(Collectors.toList()));
    }

    @Test
    public void testDatabricksSourceReadsWithAQuery() {
        // the job of the user: the schema bronze is dropped by the generic dialect
        String config = "env { parallelism = 1, job.mode = \"BATCH\" }\n"
                + "source { Jdbc { url = \"jdbc:databricks://dbc-1.cloud.databricks.com:443/default;transportMode=http;"
                + "ConnCatalog=dev_corporate;OAuth2Secret=${stconn.dbx.client_secret}\", "
                + "driver = \"com.databricks.client.jdbc.Driver\", table_path = \"dev_corporate.bronze.ad_daily\" } }\n"
                + "sink { Console {} }";
        List<TuningItem> items = tuner.check(config, List.of());
        TuningItem removed = items.stream().filter(item -> item.option().equals("table_path")).findFirst()
                .orElseThrow();
        Assertions.assertTrue(removed.required());
        Assertions.assertTrue(removed.value().startsWith("removed"));
        TuningItem query = items.stream().filter(item -> item.option().equals("query")).findFirst().orElseThrow();
        Assertions.assertEquals("\"SELECT * FROM dev_corporate.bronze.ad_daily\"", query.value());
        Assertions.assertTrue(query.required());
        // a Databricks url has no MySQL or PostgreSQL parameter to add
        Assertions.assertTrue(items.stream().noneMatch(item -> item.option().equals("url")), items.toString());

        // two parts are replaced too
        Assertions.assertEquals("\"SELECT * FROM bronze.ad_daily\"", tuner.check(config.replace(
                "dev_corporate.bronze.ad_daily", "bronze.ad_daily"), List.of()).stream()
                .filter(item -> item.option().equals("query")).findFirst().orElseThrow().value());

        // already a query
        String withQuery = config.replace("table_path = \"dev_corporate.bronze.ad_daily\"",
                "query = \"SELECT * FROM dev_corporate.bronze.ad_daily\"");
        Assertions.assertTrue(tuner.check(withQuery, List.of()).stream()
                .noneMatch(item -> item.option().equals("query") || item.option().equals("table_path")));

        // the table_path of the other databases is kept
        String mysql = "env { job.mode = \"BATCH\" }\n"
                + "source { Jdbc { url = \"jdbc:mysql://m:3306/shop?useCursorFetch=true&zeroDateTimeBehavior="
                + "convertToNull\", table_path = \"shop.orders\", fetch_size = 10000 } }\nsink { Console {} }";
        Assertions.assertTrue(tuner.check(mysql, List.of()).stream()
                .noneMatch(item -> item.option().equals("table_path")));
    }

    @Test
    public void testCheckpointTimeoutOfStreamingJobs() {
        String sink = "\nsink { Console {} }";
        // the job of the failure: no timeout, the default of the cluster is 60 seconds
        TuningItem missing = timeout("env { job.mode = \"STREAMING\", checkpoint.interval = 30000 }" + sink);
        Assertions.assertEquals("300000", missing.value());
        Assertions.assertTrue(missing.required());
        Assertions.assertTrue(missing.reason().contains("60 seconds"), missing.reason());
        // ten intervals
        Assertions.assertEquals("600000",
                timeout("env { job.mode = \"STREAMING\", checkpoint.interval = 60000 }" + sink).value());
        // too short: raised, not required
        TuningItem shortTimeout = timeout(
                "env { job.mode = \"STREAMING\", checkpoint.interval = 30000, checkpoint.timeout = 60000 }" + sink);
        Assertions.assertEquals("300000", shortTimeout.value());
        Assertions.assertFalse(shortTimeout.required());
        // a longer timeout of the user is kept
        Assertions.assertNull(timeout(
                "env { job.mode = \"STREAMING\", checkpoint.interval = 30000, checkpoint.timeout = 600000 }" + sink));
        // a batch job keeps the default of the cluster
        Assertions.assertNull(timeout("env { job.mode = \"BATCH\" }" + sink));
    }

    private TuningItem timeout(String config) {
        return tuner.check(config, List.of()).stream().filter(item -> item.option().equals("checkpoint.timeout"))
                .findFirst().orElse(null);
    }

    @Test
    public void testTunedStreamingJob() {
        String config =
                "env {\n  parallelism = 3\n  job.mode = \"STREAMING\"\n  checkpoint.interval = 30000\n  checkpoint.timeout = 300000\n}\n"
                        + "source {\n" + TUNED_KAFKA + "}\nsink {\n" + TUNED_SINK + "}";
        Assertions.assertEquals(List.of(), options(config, kafka(3L), sink(true)));
    }

    @Test
    public void testUntunedStreamingJob() {
        String config = "env {\n  parallelism = 2\n  job.mode = \"STREAMING\"\n  checkpoint.interval = 10000\n}\n"
                + "source {\n  Kafka {\n    bootstrap.servers = \"k1:9092\"\n    topic = \"orders\"\n  }\n}\n"
                + "sink {\n  Jdbc {\n    url = \"jdbc:mysql://db:3306/dw?useSSL=false\"\n    generate_sink_sql = true\n"
                + "    database = \"dw\"\n    table = \"orders\"\n  }\n}";
        List<String> options = allOptions(config, kafka(1L), sink(true));
        // In the order of the config
        Assertions.assertEquals(List.of(
                "source.Kafka consumer.group = \"ds_seatunnel_42\"",
                "source.Kafka start_mode = \"group_offsets\"",
                "source.Kafka kafka.config.auto.offset.reset = \"none\"",
                "sink.Jdbc url = \"jdbc:mysql://db:3306/dw?useSSL=false&rewriteBatchedStatements=true\"",
                "sink.Jdbc primary_keys = [\"id\"]",
                "sink.Jdbc batch_size = 100",
                "sink.Jdbc max_retries = 3",
                "env checkpoint.timeout = 300000",
                "env parallelism = 1"), options);
        List<TuningItem> items = tuner.check(config, List.of(kafka(1L), sink(true)));
        // primary_keys and checkpoint.timeout are required, max_retries too, the batch size and the parallelism are not
        Assertions.assertTrue(items.get(4).required() && !items.get(5).required() && items.get(6).required()
                && items.get(7).required() && !items.get(8).required());
        Assertions.assertTrue(SeatunnelTuner.describe(items).contains("[required]"));
    }

    @Test
    public void testStartChosenByTheUserIsKept() {
        String config = "env { job.mode = \"STREAMING\", checkpoint.interval = 30000, checkpoint.timeout = 300000 }\n"
                + "source { Kafka { bootstrap.servers = \"k1:9092\", topic = orders, "
                + "consumer.group = \"ds_seatunnel_42\", start_mode = \"earliest\" } }\n"
                + "sink { Console {} }";
        Assertions.assertEquals(List.of(), options(config, kafka(null)));
        // The property written as one quoted key
        String quoted = config.replace("start_mode = \"earliest\"",
                "start_mode = group_offsets, kafka.config { \"auto.offset.reset\" = \"earliest\" }");
        Assertions.assertEquals(List.of(), options(quoted, kafka(null)));
    }

    @Test
    public void testBatchJdbcJob() {
        String config = "env { job.mode = \"BATCH\" }\n"
                + "source { Jdbc { url = \"" + TUNED_SOURCE_URL + "\", table_path = \"shop.orders\", "
                + "fetch_size = 10000 } }\n"
                + "sink {\n" + TUNED_SINK + "}";
        Assertions.assertEquals(List.of("sink.Jdbc batch_size = 5000", "source.Jdbc split.size = 50000",
                "env parallelism = 4"), options(config, jdbcSource(5_000_000L), sink(true)));
        Assertions.assertEquals(List.of("sink.Jdbc batch_size = 5000"),
                options(config, jdbcSource(20_000L), sink(true)));
        Assertions.assertEquals(List.of("sink.Jdbc batch_size = 5000", "source.Jdbc split.size = 50000",
                "env parallelism = 8"), options(config, jdbcSource(50_000_000L), sink(true)));
        // The parallelism of the plugin wins
        String tuned = config.replace("table_path = \"shop.orders\"",
                "table_path = \"shop.orders\", parallelism = 4, split.size = 50000")
                .replace("primary_keys = [\"id\"]", "primary_keys = [\"id\"]\n    batch_size = 5000");
        Assertions.assertEquals(List.of(), options(tuned, jdbcSource(5_000_000L), sink(true)));
    }

    @Test
    public void testNoPrimaryKeyAndUnknownData() {
        String config = "env { job.mode = \"BATCH\", parallelism = 2 }\n"
                + "source { Jdbc { url = \"" + TUNED_SOURCE_URL + "\", query = \"select * from orders\", "
                + "fetch_size = 10000 } }\n"
                + "sink {\n" + TUNED_SINK.replace("    primary_keys = [\"id\"]\n", "") + "}";
        // Appended without a primary key, the parallelism of a query is not known
        Assertions.assertEquals(List.of("sink.Jdbc batch_size = 5000"), options(config, sink(false)));
        // An upsert disabled by the config
        String disabled = config.replace("table = \"orders\"",
                "table = \"orders\"\n    primary_keys = [\"id\"]\n    enable_upsert = false");
        Assertions.assertTrue(options(disabled, sink(true)).contains("sink.Jdbc enable_upsert = true"));
        Assertions.assertEquals(List.of(), tuner.check("source { Jdbc {", List.of(sink(true))));
    }

    @Test
    public void testHttpSourceAndCheckpoint() {
        String config = "env { job.mode = \"STREAMING\", parallelism = 2 }\n"
                + "source { Http { url = \"https://api.example.com/v1\", format = json } }\nsink { Console {} }";
        List<TuningItem> items = tuner.check(config, List.of());
        Assertions.assertEquals(List.of("env checkpoint.interval = 30000", "env checkpoint.timeout = 300000",
                "env parallelism = 1"),
                items.stream()
                        .map(item -> item.location() + " " + item.option() + " = " + item.value())
                        .collect(Collectors.toList()));
        // Required without a checkpoint interval
        Assertions.assertTrue(items.get(0).required());
    }

    private static ConnectionSelection keyedKafka() {
        return new ConnectionSelection(Role.SOURCE, KAFKA, List.of("orders"), null, null, null,
                List.of(new ObjectDescription("orders", "json", List.of(
                        new DescribedField("order_id", "string", false, true, "", ""),
                        new DescribedField("amount", "double", true, false, "", "")), null, "", List.of(), null, 1L)),
                "ds_seatunnel_42");
    }

    @Test
    public void testSourceKeys() {
        ConnectionSelection newTable = new ConnectionSelection(Role.SINK, MYSQL, List.of(), "dw.orders_new", null,
                null, List.of());
        String config = "env { job.mode = \"STREAMING\", checkpoint.interval = 30000, checkpoint.timeout = 300000 }\n"
                + "source {\n" + TUNED_KAFKA.replace("id = int", "order_id = string, amount = double") + "}\n"
                + "sink {\n" + TUNED_SINK.replace("table = \"orders\"", "table = \"orders_new\"")
                        .replace("    primary_keys = [\"id\"]\n", "")
                + "}";
        List<String> options = options(config, keyedKafka(), newTable);
        Assertions.assertEquals(List.of("source.Kafka schema.primaryKey = { name = \"pk\", columnNames = "
                + "[\"order_id\"] }",
                "source.Kafka schema.columns = [{ name = \"order_id\", type = \"string\", columnLength = 255, "
                        + "nullable = false }, <the other fields as { name, type }>] instead of schema.fields",
                "sink.Jdbc primary_keys = [\"order_id\"]"), options);
        // The string key with a length
        String keyed = config.replace("fields { order_id = string, amount = double }",
                "columns = [{ name = order_id, type = string, columnLength = 255, nullable = false }, "
                        + "{ name = amount, type = double }], primaryKey { name = pk, columnNames = [order_id] }")
                .replace("table = \"orders_new\"", "table = \"orders_new\"\n    primary_keys = [\"order_id\"]");
        Assertions.assertEquals(List.of(), options(keyed, keyedKafka(), newTable));
        Assertions.assertEquals(1, options(keyed.replace(", columnLength = 255", ""), keyedKafka(), newTable).size());
        // A numeric key keeps the fields
        String numeric = config.replace("order_id = string", "order_id = bigint").replace(
                "fields { order_id = bigint, amount = double }",
                "fields { order_id = bigint, amount = double }, primaryKey { name = pk, columnNames = [order_id] }")
                .replace("table = \"orders_new\"", "table = \"orders_new\"\n    primary_keys = [\"order_id\"]");
        Assertions.assertEquals(List.of(), options(numeric, keyedKafka(), newTable));
        // An existing table keeps its key, the key of the source is not used
        Assertions.assertEquals(List.of("sink.Jdbc primary_keys = [\"id\"]"),
                options(config.replace("orders_new", "orders"), keyedKafka(), sink(true)));
        // A Kafka sink is partitioned by the key
        String kafkaSink =
                "env { job.mode = \"STREAMING\", checkpoint.interval = 30000, checkpoint.timeout = 300000 }\n"
                        + "source {\n" + TUNED_KAFKA
                        + "}\nsink { Kafka { bootstrap.servers = \"k2:9092\", topic = out } }";
        Assertions.assertEquals(List.of("sink.Kafka partition_key_fields = [\"order_id\"]"),
                options(kafkaSink, keyedKafka()));
    }

    private static ConnectionSelection cdcSource(CdcSource.Mode mode) {
        return new ConnectionSelection(Role.SOURCE, MYSQL, List.of("shop.orders"), null, null, null,
                List.of(new ObjectDescription("shop.orders", "table", List.of(
                        new DescribedField("id", "INT", false, true, "", "")), null, "", List.of(), 2_000_000L, null)),
                null, new CdcSource(mode, 7L, "Asia/Shanghai"));
    }

    @Test
    public void testCdcSource() {
        String sink = "sink {\n" + TUNED_SINK.replace("table = \"orders\"", "table = \"orders_copy\"")
                .replace("    primary_keys = [\"id\"]\n", "") + "}";
        String config = "env { job.mode = \"BATCH\" }\n"
                + "source { MySQL-CDC { base-url = \"jdbc:mysql://db:3306/shop\", table-names = [\"shop.orders\"], "
                + "startup.mode = latest, stop.mode = latest } }\n" + sink;
        List<String> options = options(config, cdcSource(CdcSource.Mode.INITIAL));
        for (String expected : List.of("env job.mode = \"STREAMING\"",
                "source.MySQL-CDC startup.mode = \"initial\"", "source.MySQL-CDC stop.mode = \"never\"",
                "source.MySQL-CDC server-id = \"100112-100127\"",
                "source.MySQL-CDC server-time-zone = \"Asia/Shanghai\"", "sink.Jdbc primary_keys = [\"id\"]",
                "source.MySQL-CDC snapshot.split.size = 50000", "env parallelism = 4")) {
            Assertions.assertTrue(options.contains(expected), expected + " not in " + options);
        }
        // Tuned
        String tuned =
                "env { job.mode = \"STREAMING\", checkpoint.interval = 30000, checkpoint.timeout = 300000, parallelism = 4 }\n"
                        + "source { MySQL-CDC { base-url = \"jdbc:mysql://db:3306/shop\", table-names = [\"shop.orders\"], "
                        + "startup.mode = initial, server-id = \"100112-100127\", server-time-zone = \"Asia/Shanghai\", "
                        + "snapshot.split.size = 50000 } }\n"
                        + sink.replace("table = \"orders_copy\"",
                                "table = \"orders_copy\"\n    primary_keys = [\"id\"]");
        Assertions.assertEquals(List.of(), options(tuned, cdcSource(CdcSource.Mode.INITIAL)));
        // The changes only start from the latest position
        Assertions.assertTrue(options(tuned, cdcSource(CdcSource.Mode.INCREMENTAL))
                .contains("source.MySQL-CDC startup.mode = \"latest\""));
        // The existing rows only: a batch job
        String streamingCopy =
                "env { job.mode = \"STREAMING\", checkpoint.interval = 30000, checkpoint.timeout = 300000 }\n"
                        + "source { Jdbc { url = \"" + TUNED_SOURCE_URL + "\", table_path = \"shop.orders\", "
                        + "fetch_size = 10000, parallelism = 4, split.size = 50000 } }\n"
                        + sink.replace("table = \"orders_copy\"",
                                "table = \"orders_copy\"\n    primary_keys = [\"id\"]");
        Assertions.assertEquals(List.of("env job.mode = \"BATCH\""),
                options(streamingCopy, cdcSource(CdcSource.Mode.SNAPSHOT)));
    }

    @Test
    public void testPostgresCdcSource() {
        String config = "env { job.mode = \"STREAMING\", checkpoint.interval = 30000, checkpoint.timeout = 300000 }\n"
                + "source { Postgres-CDC { base-url = \"jdbc:postgresql://pg:5432/dw\", "
                + "table-names = [\"dw.public.orders\"], startup.mode = initial } }\nsink { Console {} }";
        SeatunnelConnection pg = new SeatunnelConnection("pg", "PG", ConnectionType.POSTGRESQL,
                Map.of("host", "pg", "port", "5432", "database", "dw", "username", "u"), Map.of("password", "p"));
        ConnectionSelection source = new ConnectionSelection(Role.SOURCE, pg, List.of("public.orders"), null, null,
                null, List.of(), null, new CdcSource(CdcSource.Mode.INITIAL, 7L, "Asia/Shanghai"));
        Assertions.assertEquals(List.of("source.Postgres-CDC slot.name = \"ds_seatunnel_7\"",
                "source.Postgres-CDC decoding.plugin.name = \"pgoutput\""), options(config, source));
    }

    @Test
    public void testSchemaChanges() {
        ConnectionSelection source = new ConnectionSelection(Role.SOURCE, MYSQL, List.of("shop.orders"), null, null,
                null, List.of(), null, new CdcSource(CdcSource.Mode.INITIAL, 7L, "Asia/Shanghai", true));
        String direct = "env { job.mode = \"STREAMING\", checkpoint.interval = 30000, checkpoint.timeout = 300000 }\n"
                + "source { MySQL-CDC { base-url = \"jdbc:mysql://db:3306/shop\", table-names = [\"shop.orders\"], "
                + "startup.mode = initial, server-id = \"100112-100127\", server-time-zone = \"Asia/Shanghai\", "
                + "schema-changes.enabled = true, plugin_output = t } }\n"
                + "sink {\n" + TUNED_SINK.replace("    primary_keys", "    plugin_input = t\n    primary_keys") + "}";
        Assertions.assertEquals(List.of(), options(direct, source));
        // Not enabled, a transform in between, a sink which may not apply the changes
        String withTransform = direct.replace("schema-changes.enabled = true, ", "")
                .replace("sink {",
                        "transform { Sql { plugin_input = t, plugin_output = u, query = \"select * from t\" } }"
                                + "\nsink {");
        List<TuningItem> items = tuner.check(withTransform, List.of(source));
        items = items.stream().filter(item -> !isJdbcDefault(item.location() + " " + item.option() + " = "
                + item.value())).collect(Collectors.toList());
        Assertions.assertEquals(List.of("source.MySQL-CDC schema-changes.enabled", "transform.Sql (the transform)"),
                items.stream().map(item -> item.location() + " " + item.option()).collect(Collectors.toList()));
        Assertions.assertTrue(items.stream().allMatch(TuningItem::required));
        String kafka = direct.substring(0, direct.indexOf("sink {"))
                + "sink { Kafka { bootstrap.servers = \"k2:9092\", topic = out, plugin_input = t } }";
        Assertions.assertTrue(
                options(kafka, source).contains("sink.Kafka (the sink) = a Jdbc sink of MySQL or PostgreSQL"));
        // Without the choice nothing is said
        ConnectionSelection plain = new ConnectionSelection(Role.SOURCE, MYSQL, List.of("shop.orders"), null, null,
                null, List.of(), null, new CdcSource(CdcSource.Mode.INITIAL, 7L, "Asia/Shanghai"));
        Assertions.assertTrue(tuner.check(withTransform, List.of(plain)).stream()
                .noneMatch(item -> item.option().equals("(the transform)")));
    }
}
