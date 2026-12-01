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

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * The connection the user selected for the source or the sink of the job, with the selected objects and their
 * fields. Rendered into the prompt, the secrets are references replaced by the master when the task runs.
 *
 * @param connection   the connection, its secrets are masked
 * @param objects      the selected topics, tables ({@code database.table} or {@code schema.table}), API paths or
 *                     WebSocket subscription messages
 * @param newTable     the table to create in the sink database, instead of an existing table
 * @param path         the target path of an S3 sink
 * @param fileFormat   the file format of an S3 sink, e.g. parquet
 * @param descriptions the fields of the selected objects
 * @param consumerGroup the consumer group of the job of a Kafka source, e.g. the prefix with the task code; null when
 *                      the task is not known, the LLM adds a suffix to the prefix
 * @param cdc          a MySQL or PostgreSQL source read by change data capture, null for a Jdbc read
 */
public record ConnectionSelection(Role role, SeatunnelConnection connection, List<String> objects, String newTable,
        String path, String fileFormat, List<ObjectDescription> descriptions, String consumerGroup, CdcSource cdc) {

    public ConnectionSelection(Role role, SeatunnelConnection connection, List<String> objects, String newTable,
                               String path, String fileFormat, List<ObjectDescription> descriptions) {
        this(role, connection, objects, newTable, path, fileFormat, descriptions, null, null);
    }

    public ConnectionSelection(Role role, SeatunnelConnection connection, List<String> objects, String newTable,
                               String path, String fileFormat, List<ObjectDescription> descriptions,
                               String consumerGroup) {
        this(role, connection, objects, newTable, path, fileFormat, descriptions, consumerGroup, null);
    }

    static final int FETCH_SIZE = 10000;
    private static final String PLAIN_LOGIN = "org.apache.kafka.common.security.plain.PlainLoginModule";
    private static final String SCRAM_LOGIN = "org.apache.kafka.common.security.scram.ScramLoginModule";

    public ConnectionSelection {
        objects = objects == null ? List.of() : List.copyOf(objects);
        descriptions = descriptions == null ? List.of() : List.copyOf(descriptions);
        // Change data capture for the sources of MySQL and PostgreSQL only
        if (cdc != null && (role != Role.SOURCE || !supportsCdc(connection.type()))) {
            cdc = null;
        }
    }

    /** The column of the time of the write, filled by the job when the target table has it */
    public static final String INGESTION_COLUMN = "ingestion_datetime";

    /**
     * @return the name of the column of the time of the write of the tables, null when they have none
     */
    public static String ingestionColumn(List<ObjectDescription> tables) {
        return tables.stream().flatMap(table -> table.fields().stream()).map(DescribedField::name)
                .filter(name -> name.equalsIgnoreCase(INGESTION_COLUMN)).findFirst().orElse(null);
    }

    static String ingestionRules(String column) {
        return "The table has the column " + column + ", the time of the write of the row: write it with NOW() (the "
                + "time of the SeaTunnel server) in the Sql transform, `NOW() AS " + column + "`; without a Sql "
                + "transform add one between the source and the sink, `SELECT *, NOW() AS " + column + " FROM "
                + "<plugin_output of the source>`. With a custom query of the sink, add the column with its ? at the "
                + "position of the field in the INSERT, and set it in the update of a conflict as well (e.g. "
                + column + " = EXCLUDED." + column + ").\n";
    }

    /**
     * @return the same selection with another consumer group, e.g. the one the job already uses
     */
    public ConnectionSelection withConsumerGroup(String group) {
        return new ConnectionSelection(role, connection, objects, newTable, path, fileFormat, descriptions, group,
                cdc);
    }

    public static boolean supportsCdc(ConnectionType type) {
        return type == ConnectionType.MYSQL || type == ConnectionType.POSTGRESQL;
    }

    /**
     * @return whether the DDL of the source tables is applied to the sink tables: MySQL-CDC only
     */
    public boolean schemaChanges() {
        return capturesChanges() && cdc.schemaChanges() && connection.type() == ConnectionType.MYSQL;
    }

    /**
     * @return whether the job reads the changes with MySQL-CDC or Postgres-CDC
     */
    public boolean capturesChanges() {
        return cdc != null && cdc.capturesChanges();
    }

    /**
     * @return the section of the prompt for the selection
     */
    public String toPrompt() {
        StringBuilder text = new StringBuilder();
        String side = role == Role.SOURCE ? "Source" : "Sink";
        text.append("### ").append(side).append(": connection `").append(connection.key()).append("` (")
                .append(connection.type().label()).append(", \"").append(connection.name()).append("\")\n\n");
        text.append("Use this connector block, keep every value exactly as it is, including the quoted "
                + "`${stconn...}` references and the parameters of the url (tuned by the platform), and add the "
                + "options the job needs:\n```hocon\n");
        List<String> lines = options();
        text.append(connector()).append(" {\n");
        lines.forEach(line -> text.append("  ").append(line).append("\n"));
        text.append("}\n```\n");
        if (!objects.isEmpty()) {
            text.append("Selected ").append(connection.type().objectKind()).append("s: ")
                    .append(String.join(", ", objects)).append("\n");
        }
        String groupPrefix = kafkaGroupPrefix();
        if (!groupPrefix.isEmpty()) {
            text.append("The cluster only authorizes the consumer groups starting with `").append(groupPrefix)
                    .append("`: consumer.group is required, ")
                    .append(consumerGroup == null || consumerGroup.isEmpty()
                            ? "it must be the prefix followed by a suffix describing the job, never the prefix alone"
                            : "use exactly \"" + consumerGroup + "\"")
                    .append(".\n");
        } else if (role == Role.SOURCE && connection.type() == ConnectionType.KAFKA && consumerGroup != null
                && !consumerGroup.isEmpty()) {
            text.append("consumer.group \"").append(consumerGroup).append("\" is the own group of the task: keep it, "
                    + "the default group is shared by all the jobs.\n");
        }
        if (role == Role.SOURCE && connection.type() == ConnectionType.KAFKA) {
            text.append("Always start_mode = \"group_offsets\" with auto.offset.reset = \"none\": the job continues "
                    + "from the committed offsets of its group; when they expired (deleted by the retention of the "
                    + "topic) the job fails instead of skipping the messages. Another start_mode would be applied "
                    + "again by every retry, rerun and start of the task. When the user asks for a start (the "
                    + "latest, the earliest or a time), keep the config and tell the user to choose it in \"设置消费起点\" "
                    + "(Start position) of the task after saving it, or in the start dialog: it is set once in the "
                    + "consumer group.\n");
        }
        if (connection.type() == ConnectionType.WEBSOCKET) {
            text.append("WebSocket is a streaming source: the messages are parsed with `schema` (format json or text, "
                    + "write the schema from the source fields). With job.mode = \"BATCH\" set max_records or "
                    + "read_timeout_ms, otherwise the job never ends. Keep open_messages in this order, the first "
                    + "messages authenticate and subscribe.\n");
        }
        if (connection.type() == ConnectionType.DATABRICKS) {
            text.append(databricksRules());
        }
        if (newTable != null && !newTable.isEmpty()) {
            text.append(connection.type().autoCreateTable()
                    ? "The target table `" + newTable + "` does not exist: create it from the source fields with "
                            + "generate_sink_sql = true and schema_save_mode = \"CREATE_SCHEMA_WHEN_NOT_EXIST\".\n"
                    : "The target table `" + newTable + "` does not exist and " + connection.type().label()
                            + " tables can not be created by the job: give the user the CREATE TABLE statement to "
                            + "run first.\n");
        }
        if (role == Role.SOURCE && !keyFields().isEmpty()) {
            text.append(sourceKeyRules(keyFields()));
        }
        if (cdc != null) {
            text.append(cdcRules());
        }
        if (writesExistingTable()) {
            text.append(existingTableRules());
            if (!descriptions.isEmpty()) {
                text.append(primaryKeyRules());
            }
            String ingestion = ingestionColumn(descriptions);
            if (ingestion != null) {
                text.append(ingestionRules(ingestion));
            }
        }
        if (!descriptions.isEmpty()) {
            text.append(role == Role.SOURCE ? "Source fields:\n" : "Sink table structure:\n");
            descriptions.forEach(description -> text.append(description.toPrompt()));
        }
        return text.toString();
    }

    /**
     * @return whether the job writes tables which exist: their structure is the contract of the job
     */
    public boolean writesExistingTable() {
        return role == Role.SINK && (newTable == null || newTable.isEmpty()) && !objects.isEmpty()
                && "table".equals(connection.type().objectKind());
    }

    static String existingTableRules() {
        return "The target table exists: its structure below is the contract of the job, the source adapts to it.\n"
                + "- Write only its columns, with the exact column names (same case); the source fields without a "
                + "column are not written, list them in the explanation.\n"
                + "- The types follow the columns: the `schema` of a Kafka / Http / WebSocket source uses the "
                + "\"schema type\" given for each column below (never the type guessed from the messages, e.g. a "
                + "BIGINT column is \"bigint\" even when the sampled values are small, a DECIMAL column is "
                + "\"decimal(p, s)\" even when the values look like doubles), and the names are the column names "
                + "unless a field of the messages has another name: then rename it with a `Sql` or `FieldMapper` "
                + "transform. Convert the values which can not be parsed with the column type (e.g. epoch numbers "
                + "into a DATETIME column) with a `Sql` transform.\n"
                + "- A column which is not null and has no default must get a value; if no source field can give it, "
                + "say so in the explanation, never invent a value.\n"
                + "- Several source tables (tables_configs / table_list) merged into it: each of them is mapped to its "
                + "columns.\n"
                + "- Keep the table and its data: never schema_save_mode = \"RECREATE_SCHEMA\" or data_save_mode = "
                + "\"DROP_DATA\".\n";
    }

    /**
     * @return the fields identifying a row of the source: chosen by the user, or the primary key of the table
     */
    public List<String> keyFields() {
        if (role != Role.SOURCE) {
            return List.of();
        }
        return descriptions.stream().flatMap(description -> description.fields().stream())
                .filter(DescribedField::primaryKey).map(DescribedField::name).distinct().collect(Collectors.toList());
    }

    private String cdcRules() {
        if (!cdc.capturesChanges()) {
            return "The user wants the existing rows only (a full copy): a BATCH job reading the tables with this Jdbc "
                    + "block, `table_path` for one table, `table_list = [{ table_path = ... }, ...]` for several, so "
                    + "that the job ends after the copy.\n";
        }
        String plugin = connector();
        return "The tables are read by change data capture with " + plugin + " (" + (cdc.mode() == CdcSource.Mode.INITIAL
                ? "the existing rows, then the changes"
                : "the changes from now on, not the existing rows")
                + "): job.mode = \"STREAMING\" with checkpoint.interval; keep startup.mode, "
                + (connection.type() == ConnectionType.MYSQL ? "server-id and server-time-zone" : "slot.name")
                + " of the block as they are, no stop.mode. The rows carry inserts, updates and deletes: a JDBC sink "
                + "needs primary_keys (the key of the table) so that the updates and the deletes are applied, a Kafka "
                + "sink keeps the kind of change with format = \"debezium_json\". Several tables into tables of the "
                + "same name: the sink table is \"${table_name}\". Never query or table_path in a CDC source."
                + (connection.type() == ConnectionType.POSTGRESQL
                        ? " Tell the user that the replication slot stays when the job stops: when the task is retired, "
                                + "drop it with SELECT pg_drop_replication_slot('" + (cdc.slotName() == null
                                        ? "<slot>"
                                        : cdc.slotName())
                                + "'), otherwise PostgreSQL keeps the WAL for it."
                        : "")
                + (schemaChanges()
                        ? " The DDL of the source tables (add, modify, drop or rename a column) is applied to the sink "
                                + "tables (schema-changes.enabled = true): write the source straight to the sink, "
                                + "WITHOUT any transform (a transform fails the job on the first DDL), into a Jdbc sink "
                                + "of MySQL or PostgreSQL with the same column names; if the user needs a rename or a "
                                + "conversion, explain that it can not be combined with the schema changes."
                        : "")
                + "\n";
    }

    static String sourceKeyRules(List<String> keys) {
        String list = keys.stream().map(key -> "\"" + key + "\"").collect(Collectors.joining(", "));
        return "The key of the source rows is " + keys + " (chosen by the user or the primary key of the table): "
                + "a new target table is created with this primary key (for a Kafka / Http / WebSocket source add "
                + "`primaryKey { name = \"pk\", columnNames = [" + list + "] }` to its `schema`; a string key column "
                + "must have a length, otherwise the table gets a TEXT key which MySQL rejects: write that schema with "
                + "`columns = [{ name = ..., type = \"string\", columnLength = 255, nullable = false }, ...]` "
                + "listing every field instead of `fields`; a numeric key keeps `fields`) "
                + "and the sink sets primary_keys = [" + list + "] (with the names after a rename) so that the rows are "
                + "updated by key; a Kafka sink sets partition_key_fields = [" + list + "] so that the messages of a key "
                + "keep their order. An existing target table with a primary key keeps its own key.\n";
    }

    /**
     * @return the primary key columns of the selected existing table, empty without one
     */
    public List<String> primaryKeys() {
        if (!writesExistingTable() || descriptions.isEmpty()) {
            return List.of();
        }
        return descriptions.get(0).fields().stream().filter(DescribedField::primaryKey).map(DescribedField::name)
                .collect(Collectors.toList());
    }

    private String primaryKeyRules() {
        List<String> keys = primaryKeys();
        if (keys.isEmpty()) {
            return "The target table has no primary key: the rows are appended, tell the user that running the job "
                    + "again writes the rows again.\n";
        }
        return "The target table has the primary key " + keys + ": set primary_keys = ["
                + keys.stream().map(key -> "\"" + key + "\"").collect(Collectors.joining(", "))
                + "] in the sink so that the rows are updated by key (upsert): a job run again, or restarted from a "
                + "checkpoint, does not fail on duplicate keys.\n";
    }

    /**
     * @return the consumer group prefix of a Kafka source, empty when the groups are not restricted
     */
    String kafkaGroupPrefix() {
        return role == Role.SOURCE && connection.type() == ConnectionType.KAFKA
                ? KafkaConsumerGroups.prefix(connection)
                : "";
    }

    /**
     * @return the SeaTunnel connector name
     */
    public String connector() {
        switch (connection.type()) {
            case KAFKA:
                return "Kafka";
            case MYSQL:
                return capturesChanges() ? "MySQL-CDC" : "Jdbc";
            case POSTGRESQL:
                return capturesChanges() ? "Postgres-CDC" : "Jdbc";
            case CLICKHOUSE:
                return "Clickhouse";
            case DATABRICKS:
                return "Jdbc";
            case HTTP:
                return "Http";
            case WEBSOCKET:
                return "WebSocket";
            case S3:
                return "S3File";
            default:
                throw new IllegalStateException("Unknown type " + connection.type());
        }
    }

    List<String> options() {
        switch (connection.type()) {
            case KAFKA:
                return kafkaOptions();
            case MYSQL:
            case POSTGRESQL:
                return capturesChanges() ? cdcOptions() : jdbcOptions();
            case CLICKHOUSE:
                return clickhouseOptions();
            case DATABRICKS:
                return databricksOptions();
            case HTTP:
                return httpOptions();
            case WEBSOCKET:
                return websocketOptions();
            case S3:
                return s3Options();
            default:
                return List.of();
        }
    }

    private List<String> kafkaOptions() {
        List<String> lines = new ArrayList<>();
        lines.add("bootstrap.servers = " + quote(connection.param("bootstrap_servers")));
        if (!objects.isEmpty()) {
            lines.add("topic = " + quote(String.join(",", objects)));
        }
        boolean source = role == Role.SOURCE;
        if (source && consumerGroup != null && !consumerGroup.isEmpty()) {
            lines.add("consumer.group = " + quote(consumerGroup));
        }
        List<String> config = new ArrayList<>();
        if (source) {
            // From the committed offsets of the group; expired offsets fail the job instead of skipping messages
            // (the start position of a new group is set by the user before its first run)
            lines.add("start_mode = \"group_offsets\"");
            config.add("auto.offset.reset = \"none\"");
        }
        String protocol = connection.param("security_protocol");
        if (!protocol.equals("PLAINTEXT")) {
            config.add("security.protocol = " + quote(protocol));
        }
        if (protocol.startsWith("SASL")) {
            String mechanism = connection.param("sasl_mechanism");
            config.add("sasl.mechanism = " + quote(mechanism));
            String jaas = (mechanism.startsWith("SCRAM") ? SCRAM_LOGIN : PLAIN_LOGIN) + " required username=\""
                    + connection.param("sasl_username") + "\" password=\"" + connection.placeholder("sasl_password")
                    + "\";";
            config.add("sasl.jaas.config = " + quote(jaas));
        }
        if (connection.hasSecret("ssl_ca_pem")) {
            config.add("ssl.truststore.type = \"PEM\"");
            config.add("ssl.truststore.certificates = " + quote(connection.placeholder("ssl_ca_pem")));
        }
        if (connection.hasSecret("ssl_cert_pem") && connection.hasSecret("ssl_key_pem")) {
            config.add("ssl.keystore.type = \"PEM\"");
            config.add("ssl.keystore.certificate.chain = " + quote(connection.placeholder("ssl_cert_pem")));
            config.add("ssl.keystore.key = " + quote(connection.placeholder("ssl_key_pem")));
            if (connection.hasSecret("ssl_key_password")) {
                config.add("ssl.key.password = " + quote(connection.placeholder("ssl_key_password")));
            }
        }
        if (!config.isEmpty()) {
            lines.add("kafka.config = {");
            config.forEach(line -> lines.add("  " + line));
            lines.add("}");
        }
        return lines;
    }

    private List<String> jdbcOptions() {
        List<String> lines = new ArrayList<>();
        boolean mysql = connection.type() == ConnectionType.MYSQL;
        String database = connection.param("database");
        if (mysql && database.isEmpty() && !objects.isEmpty() && objects.get(0).contains(".")) {
            database = objects.get(0).substring(0, objects.get(0).indexOf('.'));
        }
        String params = tunedJdbcParams(connection.type(), role, connection.param("jdbc_params"));
        String url = (mysql ? "jdbc:mysql://" : "jdbc:postgresql://") + connection.param("host") + ":"
                + connection.param("port") + "/" + database + (params.isEmpty() ? "" : "?" + params);
        lines.add("url = " + quote(url));
        lines.add("driver = " + quote(mysql ? "com.mysql.cj.jdbc.Driver" : "org.postgresql.Driver"));
        lines.add("username = " + quote(connection.param("username")));
        lines.add("password = " + quote(connection.placeholder("password")));
        if (role == Role.SOURCE) {
            // Read by chunks instead of the whole split in memory
            lines.add("fetch_size = " + FETCH_SIZE);
        }
        return lines;
    }

    /**
     * MySQL-CDC or Postgres-CDC: the tables, the start and the replication identity of the task.
     */
    private List<String> cdcOptions() {
        List<String> lines = new ArrayList<>();
        boolean mysql = connection.type() == ConnectionType.MYSQL;
        String database = connection.param("database");
        List<String> tables = new ArrayList<>();
        List<String> databases = new ArrayList<>();
        for (String object : objects) {
            // MySQL: database.table; PostgreSQL: schema.table of the database of the connection
            String table = mysql ? object : database + "." + object;
            tables.add(table);
            String name = table.substring(0, table.indexOf('.'));
            if (!databases.contains(name)) {
                databases.add(name);
            }
        }
        if (databases.isEmpty() && !database.isEmpty()) {
            databases.add(database);
        }
        String urlDatabase = mysql && !databases.isEmpty() ? databases.get(0) : database;
        String params = connection.param("jdbc_params").trim().replaceAll("^[?&]+|&+$", "");
        lines.add("base-url = " + quote((mysql ? "jdbc:mysql://" : "jdbc:postgresql://") + connection.param("host")
                + ":" + connection.param("port") + "/" + urlDatabase + (params.isEmpty() ? "" : "?" + params)));
        lines.add("username = " + quote(connection.param("username")));
        lines.add("password = " + quote(connection.placeholder("password")));
        if (!databases.isEmpty()) {
            lines.add("database-names = " + list(databases));
        }
        if (!tables.isEmpty()) {
            lines.add("table-names = " + list(tables));
        }
        lines.add("startup.mode = " + quote(cdc.startupMode()));
        if (mysql) {
            if (cdc.serverIdRange() != null) {
                lines.add("server-id = " + quote(cdc.serverIdRange()));
            }
            if (cdc.serverTimeZone() != null && !cdc.serverTimeZone().isEmpty()) {
                lines.add("server-time-zone = " + quote(cdc.serverTimeZone()));
            }
            if (cdc.schemaChanges()) {
                lines.add("schema-changes.enabled = true");
            }
        } else {
            if (cdc.slotName() != null) {
                lines.add("slot.name = " + quote(cdc.slotName()));
            }
            lines.add("decoding.plugin.name = \"pgoutput\"");
        }
        return lines;
    }

    private static String list(List<String> values) {
        return values.stream().map(ConnectionSelection::quote).collect(Collectors.joining(", ", "[", "]"));
    }

    /**
     * The JDBC parameters of the job: the parameters of the user, then the recommended ones the user did not write.
     * The parameters changing the meaning of the data (time zone, tinyInt1isBit) or the security (SSL) are the
     * ones of the user only.
     */
    static String tunedJdbcParams(ConnectionType type, Role role, String userParams) {
        String params = userParams == null ? "" : userParams.trim().replaceAll("^[?&]+|&+$", "");
        Set<String> keys = new HashSet<>();
        for (String pair : params.split("&")) {
            if (!pair.isBlank()) {
                keys.add(pair.split("=", 2)[0].trim().toLowerCase(Locale.ROOT));
            }
        }
        List<String> added = new ArrayList<>();
        if (type == ConnectionType.MYSQL && role == Role.SOURCE) {
            // fetch_size streams the rows only with a server cursor; the zero dates fail the job otherwise
            added.add("useCursorFetch=true");
            added.add("zeroDateTimeBehavior=convertToNull");
        } else if (type == ConnectionType.MYSQL) {
            // MySQL runs the statements of a batch one by one without it
            added.add("rewriteBatchedStatements=true");
        } else if (type == ConnectionType.POSTGRESQL && role == Role.SINK) {
            added.add("reWriteBatchedInserts=true");
        }
        StringBuilder result = new StringBuilder(params);
        for (String pair : added) {
            if (!keys.contains(pair.split("=", 2)[0].toLowerCase(Locale.ROOT))) {
                result.append(result.length() == 0 ? "" : "&").append(pair);
            }
        }
        return result.toString();
    }

    private List<String> clickhouseOptions() {
        List<String> lines = new ArrayList<>();
        lines.add("host = " + quote(connection.param("host") + ":" + connection.param("port")));
        lines.add("database = " + quote(connection.param("database")));
        lines.add("username = " + quote(connection.param("username")));
        lines.add("password = " + quote(connection.hasSecret("password") ? connection.placeholder("password") : ""));
        return lines;
    }

    private List<String> httpOptions() {
        List<String> lines = new ArrayList<>();
        String base = connection.param("base_url").replaceAll("/+$", "");
        if (objects.size() == 1) {
            String object = objects.get(0);
            String url = object.matches("(?i)https?://.*") ? object
                    : base + (object.startsWith("/") ? "" : "/") + object;
            lines.add("url = " + quote(url));
        }
        lines.add("method = \"GET\"");
        List<String> headers = new ArrayList<>();
        String auth = connection.param("auth_type");
        if (auth.equals("BEARER")) {
            headers.add("Authorization = " + quote("Bearer " + connection.placeholder("token")));
        } else if (auth.equals("BASIC")) {
            headers.add("Authorization = " + quote("Basic " + connection.placeholder("basic_auth")));
        }
        headers.addAll(plainHeaders());
        if (!headers.isEmpty()) {
            lines.add("headers {");
            headers.forEach(header -> lines.add("  " + header));
            lines.add("}");
        }
        return lines;
    }

    /**
     * The url of the Databricks JDBC driver with the authentication, the secret is a reference. As a sink, the
     * catalog is the database and the table is schema.table. As a source, a query with the three-part name: the
     * generic JDBC dialect of SeaTunnel 2.3.13 drops the schema of a table_path (catalog.schema.table is read as
     * catalog.table).
     */
    private List<String> databricksOptions() {
        List<String> lines = new ArrayList<>();
        lines.add("url = " + quote(DatabricksUrl.of(connection, connection::placeholder)));
        lines.add("driver = " + quote(DatabricksUrl.DRIVER));
        if (role == Role.SINK) {
            lines.add("database = " + quote(connection.param("catalog").trim()));
            if (objects.size() == 1) {
                String table = objects.get(0);
                lines.add("table = " + quote(table.contains(".") ? table
                        : connection.param("schema").trim() + "." + table));
            }
            lines.add("generate_sink_sql = true");
        } else if (objects.size() == 1) {
            lines.add("query = " + quote("SELECT * FROM " + databricksTable(objects.get(0))));
        }
        return lines;
    }

    /**
     * @param table schema.table of the picker, or a table of the default schema
     * @return catalog.schema.table
     */
    private String databricksTable(String table) {
        return connection.param("catalog").trim() + "."
                + (table.contains(".") ? table : connection.param("schema").trim() + "." + table);
    }

    private String databricksRules() {
        if (role == Role.SOURCE) {
            return "Databricks is read with the generic JDBC dialect, which drops the schema of a table_path "
                    + "(catalog.schema.table is read as catalog.table and the table is not found): read with "
                    + "`query` and the three-part name"
                    + (objects.size() == 1 ? " `" + databricksTable(objects.get(0)) + "`" : "")
                    + ", never with table_path; select only the fields the user needs. Keep the url exactly as given, "
                    + "the secret is injected when the task runs.\n";
        }
        return "Databricks is written with the generic JDBC dialect: the target table must exist, never use "
                + "schema_save_mode or data_save_mode; when the user needs a new table, give the CREATE TABLE ... "
                + "USING DELTA statement (STRING, BIGINT, INT, DOUBLE, DECIMAL(p,s), BOOLEAN, DATE, TIMESTAMP) to "
                + "run first. Set batch_size = 1000 or more. Keep the url exactly as given, the secret is injected "
                + "when the task runs.\n";
    }

    /**
     * The url, the headers with the authentication, then the authentication message and the selected subscriptions
     * as open_messages.
     */
    private List<String> websocketOptions() {
        List<String> lines = new ArrayList<>();
        lines.add("url = " + quote(connection.param("url")));
        List<String> headers = new ArrayList<>();
        String auth = connection.param("auth_type");
        if (auth.equals("BEARER")) {
            headers.add("Authorization = " + quote("Bearer " + connection.placeholder("token")));
        } else if (auth.equals("HEADER") && !connection.param("header_name").isEmpty()) {
            headers.add(quote(connection.param("header_name").trim()) + " = "
                    + quote(connection.placeholder("header_value")));
        }
        headers.addAll(plainHeaders());
        if (!headers.isEmpty()) {
            lines.add("headers {");
            headers.forEach(header -> lines.add("  " + header));
            lines.add("}");
        }
        List<String> messages = new ArrayList<>();
        if (auth.equals("MESSAGE") && connection.hasSecret("auth_message")) {
            messages.add(quote(connection.placeholder("auth_message")));
        }
        objects.forEach(object -> messages.add(quote(object)));
        if (!messages.isEmpty()) {
            lines.add("open_messages = [" + String.join(", ", messages) + "]");
        }
        lines.add("format = " + quote(connection.param("format").toLowerCase(java.util.Locale.ROOT)));
        return lines;
    }

    /**
     * The headers which are not secret, one {@code Name: value} per line.
     */
    private List<String> plainHeaders() {
        List<String> headers = new ArrayList<>();
        for (String header : connection.param("headers").split("\\r?\\n")) {
            int colon = header.indexOf(':');
            if (colon > 0) {
                headers.add(quote(header.substring(0, colon).trim()) + " = "
                        + quote(header.substring(colon + 1).trim()));
            }
        }
        return headers;
    }

    private List<String> s3Options() {
        List<String> lines = new ArrayList<>();
        lines.add("bucket = " + quote("s3a://" + connection.param("bucket")));
        if (path != null && !path.isEmpty()) {
            lines.add("path = " + quote(path.startsWith("/") ? path : "/" + path));
        }
        lines.add("tmp_path = \"/tmp/seatunnel\"");
        String endpoint = connection.param("endpoint");
        lines.add("fs.s3a.endpoint = " + quote(endpoint.isEmpty()
                ? "s3." + connection.param("region") + ".amazonaws.com"
                : endpoint));
        if (connection.param("auth_type").equals("ACCESS_KEY")) {
            lines.add("fs.s3a.aws.credentials.provider = "
                    + "\"org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider\"");
            lines.add("access_key = " + quote(connection.param("access_key")));
            lines.add("secret_key = " + quote(connection.placeholder("secret_key")));
        } else {
            lines.add("fs.s3a.aws.credentials.provider = \"com.amazonaws.auth.InstanceProfileCredentialsProvider\"");
        }
        if (fileFormat != null && !fileFormat.isEmpty()) {
            lines.add("file_format_type = " + quote(fileFormat.toLowerCase(Locale.ROOT)));
        }
        return lines;
    }

    /**
     * @return a HOCON string
     */
    static String quote(String value) {
        return "\"" + value.replace("\\", "\\\\").replace("\"", "\\\"").replace("\n", "\\n") + "\"";
    }

    /**
     * @return the selection summary shown in the chat when the user changes the selection
     */
    public String summary() {
        return connection.name() + (objects.isEmpty() ? "" : " / " + objects.stream().collect(Collectors.joining(
                ", ")));
    }
}
