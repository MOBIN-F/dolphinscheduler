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

import org.apache.dolphinscheduler.ai.config.AiProperties;
import org.apache.dolphinscheduler.ai.connection.BrowseNode;
import org.apache.dolphinscheduler.ai.connection.ConnectionBrowser;
import org.apache.dolphinscheduler.ai.connection.ConnectionType;
import org.apache.dolphinscheduler.ai.connection.DatabricksUrl;
import org.apache.dolphinscheduler.ai.connection.DescribedField;
import org.apache.dolphinscheduler.ai.connection.ObjectDescription;
import org.apache.dolphinscheduler.ai.connection.SeatunnelConnection;
import org.apache.dolphinscheduler.api.dto.seatunnel.CdcCheckItem;
import org.apache.dolphinscheduler.common.utils.JSONUtils;
import org.apache.dolphinscheduler.plugin.datasource.api.utils.DataSourceUtils;
import org.apache.dolphinscheduler.spi.datasource.ConnectionParam;
import org.apache.dolphinscheduler.spi.enums.DbType;

import java.io.File;
import java.net.URL;
import java.net.URLClassLoader;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.Driver;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import org.springframework.stereotype.Component;

/**
 * Browses the databases, tables and columns of the MySQL, PostgreSQL and ClickHouse connections, with the
 * datasource plugins of DolphinScheduler: the same drivers, URLs and parameter checks as the datasource center.
 * The Databricks connections use the Databricks JDBC driver, loaded in its own class loader from the configured jar
 * so that its dependencies do not conflict with the ones of the api-server.
 */
@Component
public class JdbcConnectionBrowser implements ConnectionBrowser {

    static final int MAX_TABLES = 2000;

    /**
     * Connecting may wait for a stopped SQL warehouse to start, within the timeout of the browser in the UI
     */
    private static final long DATABRICKS_CONNECT_SECONDS = 50;

    private final AiProperties aiProperties;
    private volatile Driver databricksDriver;

    public JdbcConnectionBrowser(AiProperties aiProperties) {
        this.aiProperties = aiProperties;
    }

    private static final Set<String> SYSTEM_DATABASES = new HashSet<>(java.util.Arrays.asList(
            "information_schema", "mysql", "performance_schema", "sys", "pg_catalog", "pg_toast", "system"));

    @Override
    public boolean supports(ConnectionType type) {
        return type == ConnectionType.MYSQL || type == ConnectionType.POSTGRESQL || type == ConnectionType.CLICKHOUSE
                || type == ConnectionType.DATABRICKS;
    }

    @Override
    public void test(SeatunnelConnection connection) throws SQLException {
        try (Connection jdbc = connect(connection)) {
            jdbc.getMetaData();
        }
    }

    @Override
    public List<BrowseNode> list(SeatunnelConnection connection, String parent) throws SQLException {
        try (Connection jdbc = connect(connection)) {
            return parent == null || parent.isEmpty() ? databases(connection.type(), jdbc)
                    : tables(connection.type(), jdbc, parent);
        }
    }

    private List<BrowseNode> databases(ConnectionType type, Connection jdbc) throws SQLException {
        List<BrowseNode> nodes = new ArrayList<>();
        if (type == ConnectionType.DATABRICKS) {
            // The schemas of the catalog of the connection
            try (ResultSet schemas = jdbc.getMetaData().getSchemas(jdbc.getCatalog(), null)) {
                while (schemas.next()) {
                    addDatabase(nodes, schemas.getString("TABLE_SCHEM"));
                }
            }
            return nodes;
        }
        if (type == ConnectionType.POSTGRESQL) {
            // The database is fixed by the connection, browse its schemas
            try (ResultSet schemas = jdbc.getMetaData().getSchemas()) {
                while (schemas.next()) {
                    addDatabase(nodes, schemas.getString("TABLE_SCHEM"));
                }
            }
            return nodes;
        }
        try (
                Statement statement = jdbc.createStatement();
                ResultSet databases = statement.executeQuery("SHOW DATABASES")) {
            while (databases.next()) {
                addDatabase(nodes, databases.getString(1));
            }
        }
        return nodes;
    }

    private static void addDatabase(List<BrowseNode> nodes, String name) {
        if (name != null && !SYSTEM_DATABASES.contains(name.toLowerCase(Locale.ROOT))
                && !name.toLowerCase(Locale.ROOT).startsWith("pg_temp")) {
            nodes.add(new BrowseNode(name, name, false));
        }
    }

    private List<BrowseNode> tables(ConnectionType type, Connection jdbc, String database) throws SQLException {
        List<BrowseNode> nodes = new ArrayList<>();
        if (type == ConnectionType.CLICKHOUSE) {
            try (
                    PreparedStatement statement = jdbc.prepareStatement(
                            "SELECT name FROM system.tables WHERE database = ? ORDER BY name LIMIT " + MAX_TABLES)) {
                statement.setString(1, database);
                try (ResultSet tables = statement.executeQuery()) {
                    while (tables.next()) {
                        nodes.add(new BrowseNode(tables.getString(1), database + "." + tables.getString(1), true));
                    }
                }
            }
            return nodes;
        }
        DatabaseMetaData metaData = jdbc.getMetaData();
        boolean mysql = type == ConnectionType.MYSQL;
        String catalog = mysql ? database : type == ConnectionType.DATABRICKS ? jdbc.getCatalog() : null;
        try (
                ResultSet tables = metaData.getTables(catalog, mysql ? null : database, "%",
                        new String[]{"TABLE", "VIEW", "PARTITIONED TABLE"})) {
            while (tables.next() && nodes.size() < MAX_TABLES) {
                String table = tables.getString("TABLE_NAME");
                nodes.add(new BrowseNode(table, database + "." + table, true));
            }
        }
        return nodes;
    }

    @Override
    public ObjectDescription describe(SeatunnelConnection connection, String object) throws SQLException {
        int dot = object.indexOf('.');
        if (dot <= 0) {
            throw new IllegalArgumentException("The table must be database.table or schema.table: " + object);
        }
        String database = object.substring(0, dot);
        String table = object.substring(dot + 1);
        try (Connection jdbc = connect(connection)) {
            List<DescribedField> fields = connection.type() == ConnectionType.CLICKHOUSE
                    ? clickhouseColumns(jdbc, database, table)
                    : columns(connection.type(), jdbc, database, table);
            if (fields.isEmpty()) {
                throw new IllegalArgumentException("Table " + object + " not found");
            }
            // The size of the table decides the parallelism of the job
            return new ObjectDescription(object, "table", fields, null, "", List.of())
                    .withRowCount(rowCount(connection.type(), jdbc, database, table));
        }
    }

    /**
     * @return the estimated rows of a table from the statistics of the database, null when not known
     */
    static Long rowCount(ConnectionType type, Connection jdbc, String database, String table) {
        String sql;
        switch (type) {
            case MYSQL:
                sql = "SELECT TABLE_ROWS FROM information_schema.TABLES WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?";
                break;
            case POSTGRESQL:
                sql = "SELECT c.reltuples::bigint FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
                        + "WHERE n.nspname = ? AND c.relname = ?";
                break;
            case CLICKHOUSE:
                sql = "SELECT total_rows FROM system.tables WHERE database = ? AND name = ?";
                break;
            default:
                return null;
        }
        try (PreparedStatement statement = jdbc.prepareStatement(sql)) {
            statement.setString(1, database);
            statement.setString(2, table);
            try (ResultSet rows = statement.executeQuery()) {
                if (rows.next()) {
                    long count = rows.getLong(1);
                    // -1: PostgreSQL has never analyzed the table
                    return rows.wasNull() || count < 0 ? null : count;
                }
            }
        } catch (SQLException e) {
            // The statistics are optional
        }
        return null;
    }

    private List<DescribedField> columns(ConnectionType type, Connection jdbc, String database,
                                         String table) throws SQLException {
        DatabaseMetaData metaData = jdbc.getMetaData();
        boolean mysql = type == ConnectionType.MYSQL;
        String catalog = mysql ? database : type == ConnectionType.DATABRICKS ? jdbc.getCatalog() : null;
        String schema = mysql ? null : database;
        Set<String> primaryKeys = new HashSet<>();
        try (ResultSet keys = metaData.getPrimaryKeys(catalog, schema, table)) {
            while (keys.next()) {
                primaryKeys.add(keys.getString("COLUMN_NAME"));
            }
        } catch (SQLException e) {
            // The primary keys are informational in Databricks and may not be listed
            if (type != ConnectionType.DATABRICKS) {
                throw e;
            }
        }
        List<DescribedField> fields = new ArrayList<>();
        try (ResultSet columns = metaData.getColumns(catalog, schema, table, "%")) {
            while (columns.next()) {
                String name = columns.getString("COLUMN_NAME");
                String typeName = columns.getString("TYPE_NAME");
                int size = columns.getInt("COLUMN_SIZE");
                int digits = columns.getInt("DECIMAL_DIGITS");
                String lower = typeName.toLowerCase(Locale.ROOT);
                if (lower.contains("char")) {
                    typeName += "(" + size + ")";
                } else if (lower.contains("decimal") || lower.contains("numeric")) {
                    typeName += "(" + size + "," + digits + ")";
                }
                fields.add(new DescribedField(name, typeName,
                        columns.getInt("NULLABLE") != DatabaseMetaData.columnNoNulls, primaryKeys.contains(name),
                        "", columns.getString("REMARKS"), hasDefault(columns)));
            }
        }
        return fields;
    }

    /**
     * @return the prerequisites of change data capture on the database of a MySQL or PostgreSQL connection
     */
    public List<CdcCheckItem> cdcCheck(SeatunnelConnection connection) throws SQLException {
        try (Connection jdbc = connect(connection)) {
            return connection.type() == ConnectionType.MYSQL ? mysqlCdcCheck(jdbc, connection)
                    : postgresCdcCheck(jdbc, connection);
        }
    }

    static List<CdcCheckItem> mysqlCdcCheck(Connection jdbc, SeatunnelConnection connection) throws SQLException {
        List<CdcCheckItem> items = new ArrayList<>();
        String logBin;
        String format;
        String rowImage;
        String timeZone;
        String systemTimeZone;
        try (
                Statement statement = jdbc.createStatement();
                ResultSet rows = statement.executeQuery("SELECT @@log_bin, @@binlog_format, @@binlog_row_image, "
                        + "@@time_zone, @@system_time_zone")) {
            rows.next();
            logBin = rows.getString(1);
            format = rows.getString(2);
            rowImage = rows.getString(3);
            timeZone = rows.getString(4);
            systemTimeZone = rows.getString(5);
        }
        boolean binlog = "1".equals(logBin) || "ON".equalsIgnoreCase(logBin);
        items.add(item("log_bin", binlog, logBin, "log_bin = ON (my.cnf, restart MySQL)"));
        items.add(item("binlog_format", "ROW".equalsIgnoreCase(format), format, "SET GLOBAL binlog_format = 'ROW'"));
        items.add(item("binlog_row_image", "FULL".equalsIgnoreCase(rowImage), rowImage,
                "SET GLOBAL binlog_row_image = 'FULL'"));
        List<String> grants = new ArrayList<>();
        try (
                Statement statement = jdbc.createStatement();
                ResultSet rows = statement.executeQuery("SHOW GRANTS FOR CURRENT_USER")) {
            while (rows.next()) {
                grants.add(rows.getString(1).toUpperCase(Locale.ROOT));
            }
        }
        boolean all = grants.stream().anyMatch(grant -> grant.contains("ALL PRIVILEGES ON *.*"));
        List<String> missing = new ArrayList<>();
        for (String privilege : new String[]{"REPLICATION SLAVE", "REPLICATION CLIENT", "SELECT"}) {
            if (!all && grants.stream().noneMatch(grant -> grant.contains(privilege))) {
                missing.add(privilege);
            }
        }
        items.add(item("replication_grant", missing.isEmpty(), String.join(", ", missing),
                "GRANT SELECT, RELOAD, SHOW DATABASES, REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO '"
                        + connection.param("username") + "'@'%'"));
        // MySQL-CDC reads the temporal values with server-time-zone = Asia/Shanghai
        String zone = "SYSTEM".equalsIgnoreCase(timeZone) ? systemTimeZone : timeZone;
        boolean shanghai = zone != null && (zone.equals("+08:00") || zone.equalsIgnoreCase("Asia/Shanghai")
                || zone.equalsIgnoreCase("PRC") || zone.equalsIgnoreCase("CST") || zone.equals("+08"));
        items.add(new CdcCheckItem("time_zone", shanghai ? CdcCheckItem.OK : CdcCheckItem.WARNING, zone,
                shanghai ? "" : "ai.seatunnel.cdc-server-time-zone"));
        return items;
    }

    static List<CdcCheckItem> postgresCdcCheck(Connection jdbc, SeatunnelConnection connection) throws SQLException {
        List<CdcCheckItem> items = new ArrayList<>();
        String walLevel;
        try (Statement statement = jdbc.createStatement(); ResultSet rows = statement.executeQuery("SHOW wal_level")) {
            rows.next();
            walLevel = rows.getString(1);
        }
        items.add(item("wal_level", "logical".equalsIgnoreCase(walLevel), walLevel,
                "ALTER SYSTEM SET wal_level = logical (restart PostgreSQL)"));
        boolean replication;
        boolean superuser;
        try (
                Statement statement = jdbc.createStatement();
                ResultSet rows = statement.executeQuery(
                        "SELECT rolreplication, rolsuper FROM pg_roles WHERE rolname = current_user")) {
            rows.next();
            replication = rows.getBoolean(1);
            superuser = rows.getBoolean(2);
        }
        String user = connection.param("username");
        items.add(item("replication_role", replication || superuser, String.valueOf(replication || superuser),
                "ALTER ROLE \"" + user + "\" REPLICATION"));
        int used;
        int max;
        try (
                Statement statement = jdbc.createStatement();
                ResultSet rows = statement.executeQuery("SELECT (SELECT count(*) FROM pg_replication_slots), "
                        + "current_setting('max_replication_slots')::int")) {
            rows.next();
            used = rows.getInt(1);
            max = rows.getInt(2);
        }
        items.add(item("replication_slots", used < max, used + "/" + max,
                "max_replication_slots (postgresql.conf, restart PostgreSQL), or drop the unused slots with "
                        + "pg_drop_replication_slot"));
        // pgoutput reads a publication: created by Debezium for a superuser only
        int publications;
        try (
                Statement statement = jdbc.createStatement();
                ResultSet rows = statement.executeQuery(
                        "SELECT count(*) FROM pg_publication WHERE pubname = 'dbz_publication'")) {
            rows.next();
            publications = rows.getInt(1);
        }
        boolean publication = superuser || publications > 0;
        items.add(item("publication", publication, publications > 0 ? "dbz_publication" : "",
                "CREATE PUBLICATION dbz_publication FOR ALL TABLES (as a superuser)"));
        return items;
    }

    private static CdcCheckItem item(String name, boolean ok, String value, String hint) {
        return new CdcCheckItem(name, ok ? CdcCheckItem.OK : CdcCheckItem.ERROR, value == null ? "" : value,
                ok ? "" : hint);
    }

    /**
     * @return whether the column can be left out of an insert: a default value, auto increment or generated
     */
    static boolean hasDefault(ResultSet columns) {
        try {
            if (columns.getString("COLUMN_DEF") != null) {
                return true;
            }
        } catch (SQLException e) {
            // Not given by the driver
        }
        for (String flag : new String[]{"IS_AUTOINCREMENT", "IS_GENERATEDCOLUMN"}) {
            try {
                if ("YES".equalsIgnoreCase(columns.getString(flag))) {
                    return true;
                }
            } catch (SQLException e) {
                // Not given by the driver
            }
        }
        return false;
    }

    private List<DescribedField> clickhouseColumns(Connection jdbc, String database,
                                                   String table) throws SQLException {
        List<DescribedField> fields = new ArrayList<>();
        try (
                PreparedStatement statement = jdbc.prepareStatement("SELECT name, type, is_in_primary_key, comment, "
                        + "default_kind FROM system.columns WHERE database = ? AND table = ? ORDER BY position")) {
            statement.setString(1, database);
            statement.setString(2, table);
            try (ResultSet columns = statement.executeQuery()) {
                while (columns.next()) {
                    String type = columns.getString(2);
                    // default_kind: DEFAULT, MATERIALIZED, ALIAS or EPHEMERAL, empty without an expression
                    String defaultKind = columns.getString(5);
                    fields.add(new DescribedField(columns.getString(1), type, type.startsWith("Nullable("),
                            columns.getInt(3) == 1, "", columns.getString(4),
                            defaultKind != null && !defaultKind.isEmpty()));
                }
            }
        }
        return fields;
    }

    /**
     * Connect through the datasource plugin of the type.
     */
    Connection connect(SeatunnelConnection connection) throws SQLException {
        if (connection.type() == ConnectionType.DATABRICKS) {
            return connectDatabricks(connection);
        }
        DbType dbType = dbType(connection.type());
        Map<String, Object> param = new LinkedHashMap<>();
        param.put("type", dbType.name());
        param.put("host", connection.param("host"));
        param.put("port", Integer.parseInt(connection.param("port")));
        String database = connection.param("database");
        if (database.isEmpty() && connection.type() == ConnectionType.CLICKHOUSE) {
            database = "default";
        }
        param.put("database", database);
        param.put("userName", connection.param("username"));
        param.put("password", connection.secret("password"));
        param.put("other", other(connection));
        ConnectionParam connectionParam =
                DataSourceUtils.buildConnectionParams(DataSourceUtils.buildDatasourceParam(JSONUtils.toJsonString(
                        param)));
        return DataSourceUtils.getConnection(dbType, connectionParam);
    }

    private Connection connectDatabricks(SeatunnelConnection connection) throws SQLException {
        Driver driver = databricksDriver();
        String url = DatabricksUrl.of(connection, connection::secret);
        ExecutorService executor = Executors.newSingleThreadExecutor(runnable -> {
            Thread thread = new Thread(runnable, "databricks-connect");
            thread.setDaemon(true);
            return thread;
        });
        try {
            Connection jdbc = executor.submit(() -> driver.connect(url, new Properties()))
                    .get(DATABRICKS_CONNECT_SECONDS, TimeUnit.SECONDS);
            if (jdbc == null) {
                throw new SQLException("The Databricks driver does not accept the url");
            }
            return jdbc;
        } catch (TimeoutException e) {
            throw new SQLException("No answer from Databricks within " + DATABRICKS_CONNECT_SECONDS
                    + "s, the SQL warehouse may be starting, try again in a minute");
        } catch (ExecutionException e) {
            Throwable cause = e.getCause() == null ? e : e.getCause();
            throw cause instanceof SQLException ? (SQLException) cause : new SQLException(cause.getMessage(), cause);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new SQLException("Interrupted while connecting to Databricks", e);
        } finally {
            executor.shutdownNow();
        }
    }

    /**
     * The driver from the configured jar in its own class loader, or from the libs of the api-server.
     */
    private Driver databricksDriver() throws SQLException {
        Driver driver = databricksDriver;
        if (driver != null) {
            return driver;
        }
        synchronized (this) {
            if (databricksDriver != null) {
                return databricksDriver;
            }
            String jar = aiProperties.getConnection().getDatabricksDriver();
            try {
                ClassLoader loader;
                if (jar == null || jar.trim().isEmpty()) {
                    loader = JdbcConnectionBrowser.class.getClassLoader();
                } else {
                    File file = new File(jar.trim());
                    if (!file.isFile()) {
                        throw new SQLException("The Databricks JDBC driver " + file + " is not found, check "
                                + "ai.connection.databricks-driver in application.yaml");
                    }
                    // The platform class loader as the parent, the driver brings its own dependencies
                    loader = new URLClassLoader(new URL[]{file.toURI().toURL()},
                            ClassLoader.getSystemClassLoader().getParent());
                }
                databricksDriver = (Driver) Class.forName(DatabricksUrl.DRIVER, true, loader).getDeclaredConstructor()
                        .newInstance();
                return databricksDriver;
            } catch (SQLException e) {
                throw e;
            } catch (ClassNotFoundException | NoClassDefFoundError e) {
                throw new SQLException("The Databricks JDBC driver is not configured: set ai.connection."
                        + "databricks-driver in application.yaml to the path of databricks-jdbc-3.4.3.jar", e);
            } catch (Exception e) {
                throw new SQLException("Failed to load the Databricks JDBC driver: " + e.getMessage(), e);
            }
        }
    }

    private static Map<String, String> other(SeatunnelConnection connection) {
        Map<String, String> other = new LinkedHashMap<>();
        if (connection.type() != ConnectionType.CLICKHOUSE) {
            for (String pair : connection.param("jdbc_params").split("&")) {
                int equals = pair.indexOf('=');
                if (equals > 0) {
                    other.put(pair.substring(0, equals).trim(), pair.substring(equals + 1).trim());
                }
            }
        }
        if (connection.type() == ConnectionType.MYSQL) {
            other.putIfAbsent("connectTimeout", "10000");
        } else if (connection.type() == ConnectionType.POSTGRESQL) {
            other.putIfAbsent("connectTimeout", "10");
        }
        return other;
    }

    private static DbType dbType(ConnectionType type) {
        switch (type) {
            case MYSQL:
                return DbType.MYSQL;
            case POSTGRESQL:
                return DbType.POSTGRESQL;
            case CLICKHOUSE:
                return DbType.CLICKHOUSE;
            default:
                throw new IllegalArgumentException("Not a JDBC connection: " + type);
        }
    }
}
