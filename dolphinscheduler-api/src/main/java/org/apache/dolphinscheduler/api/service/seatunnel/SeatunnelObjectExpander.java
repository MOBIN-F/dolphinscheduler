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

import org.apache.dolphinscheduler.ai.connection.BrowseNode;
import org.apache.dolphinscheduler.ai.connection.ConnectionType;
import org.apache.dolphinscheduler.ai.connection.SeatunnelConnection;
import org.apache.dolphinscheduler.ai.seatunnel.lineage.Addresses;
import org.apache.dolphinscheduler.ai.seatunnel.lineage.DeclaredObject;
import org.apache.dolphinscheduler.ai.seatunnel.lineage.PluginEnd;
import org.apache.dolphinscheduler.ai.seatunnel.lineage.TableId;
import org.apache.dolphinscheduler.ai.security.HostGuard;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.regex.PatternSyntaxException;

/**
 * Expands the regular expressions of the sources into the objects of the data sources: lists the topics, databases,
 * schemas and tables with the registered connection of the plugin (by reference or by address), or with the
 * connection written in the config. The lists are cached for one refresh, so that a cluster is listed once.
 */
class SeatunnelObjectExpander {

    /**
     * Lists the children of a parent, see {@code ConnectionBrowser#list}.
     */
    @FunctionalInterface
    interface Lister {

        List<BrowseNode> list(SeatunnelConnection connection, String parent) throws Exception;
    }

    /**
     * The objects matching a regular expression, or why it could not be expanded.
     */
    static final class Expansion {

        final List<TableId> tables;
        final String error;

        private Expansion(List<TableId> tables, String error) {
            this.tables = tables;
            this.error = error;
        }

        static Expansion of(List<TableId> tables) {
            return new Expansion(tables, null);
        }

        static Expansion failed(String error) {
            return new Expansion(Collections.emptyList(), error);
        }
    }

    private static final Pattern LITERAL_DATABASE = Pattern.compile("^([A-Za-z0-9_$-]+)(?:\\\\\\.|\\.)");
    private static final Pattern JAAS_USERNAME = Pattern.compile("username\\s*=\\s*\"([^\"]*)\"");
    private static final Pattern JAAS_PASSWORD = Pattern.compile("password\\s*=\\s*\"([^\"]*)\"");
    private static final int MAX_LISTS = 300;

    private final List<SeatunnelConnection> registered;
    private final Lister lister;
    private final HostGuard hostGuard;
    private final Map<String, List<BrowseNode>> lists = new HashMap<>();
    private final Map<String, String> failures = new HashMap<>();
    private int listCount;

    SeatunnelObjectExpander(List<SeatunnelConnection> registered, Lister lister, HostGuard hostGuard) {
        this.registered = registered;
        this.lister = lister;
        this.hostGuard = hostGuard;
    }

    /**
     * @return the registered connection of the plugin: referenced by {@code ${stconn.<key>.<field>}}, or with the
     *         same address
     */
    Optional<SeatunnelConnection> registeredOf(PluginEnd end) {
        Set<String> keys = new LinkedHashSet<>();
        for (String value : end.options().values()) {
            Matcher matcher = SeatunnelConnectionServiceImpl.REFERENCE.matcher(value);
            while (matcher.find()) {
                keys.add(matcher.group(1));
            }
        }
        for (String key : keys) {
            for (SeatunnelConnection connection : registered) {
                if (connection.key().equals(key)) {
                    return Optional.of(connection);
                }
            }
        }
        if (end.address().isEmpty()) {
            return Optional.empty();
        }
        String user = user(end);
        SeatunnelConnection sameAddress = null;
        for (SeatunnelConnection connection : registered) {
            if (connection.type().name().equals(end.category()) && end.address().equals(address(connection))) {
                // The same user first, e.g. two connections of the same database with different accounts
                if (user != null && user.equals(connection.param(connection.type() == ConnectionType.KAFKA
                        ? "sasl_username"
                        : "username"))) {
                    return Optional.of(connection);
                }
                if (sameAddress == null) {
                    sameAddress = connection;
                }
            }
        }
        return Optional.ofNullable(sameAddress);
    }

    /**
     * The normalized address of a registered connection, comparable with {@link PluginEnd#address()}.
     */
    static String address(SeatunnelConnection connection) {
        switch (connection.type()) {
            case KAFKA:
                return Addresses.normalize(connection.param("bootstrap_servers"), null);
            case HTTP:
                return Addresses.ofHttpUrl(connection.param("base_url"));
            case WEBSOCKET:
                return Addresses.ofHttpUrl(connection.param("url"));
            case S3:
                return connection.param("bucket");
            default:
                String host = connection.param("host");
                String port = connection.param("port");
                return Addresses.normalize(host.contains(":") || port.isEmpty() ? host : host + ":" + port,
                        connection.type().name());
        }
    }

    Expansion expand(PluginEnd source, DeclaredObject regex) {
        Pattern path;
        try {
            path = Pattern.compile(regex.pathRegex());
        } catch (PatternSyntaxException e) {
            return Expansion.failed("invalid regular expression " + regex.pathRegex() + ": " + e.getDescription());
        }
        SeatunnelConnection connection;
        Optional<SeatunnelConnection> registeredConnection = registeredOf(source);
        if (registeredConnection.isPresent()) {
            connection = registeredConnection.get();
        } else {
            String error = inlineError(source);
            if (error != null) {
                return Expansion.failed(error);
            }
            connection = inline(source);
        }
        try {
            switch (connection.type()) {
                case KAFKA:
                    return Expansion.of(topics(connection, path));
                case POSTGRESQL:
                    return Expansion.of(postgresTables(connection, source, regex, path));
                case MYSQL:
                case CLICKHOUSE:
                    return Expansion.of(tables(connection, source, regex, path));
                default:
                    return Expansion.failed("the objects of " + connection.type().label() + " can not be listed");
            }
        } catch (Exception e) {
            return Expansion.failed(message(e));
        }
    }

    private List<TableId> topics(SeatunnelConnection connection, Pattern path) throws Exception {
        List<TableId> tables = new ArrayList<>();
        for (BrowseNode topic : list(connection, "")) {
            if (path.matcher(topic.path()).matches()) {
                tables.add(new TableId(null, null, topic.path()));
            }
        }
        return tables;
    }

    /**
     * MySQL and ClickHouse: the databases of the expression, then their tables matched as database.table.
     */
    private List<TableId> tables(SeatunnelConnection connection, PluginEnd source, DeclaredObject regex,
                                 Pattern path) throws Exception {
        List<TableId> tables = new ArrayList<>();
        Matcher literal = LITERAL_DATABASE.matcher(regex.pathRegex());
        List<String> databases = new ArrayList<>();
        boolean tableOnly = false;
        if (regex.databaseRegex() != null) {
            Pattern database = Pattern.compile(regex.databaseRegex());
            for (BrowseNode node : list(connection, "")) {
                if (database.matcher(node.path()).matches()) {
                    databases.add(node.path());
                }
            }
        } else if (literal.find()) {
            databases.add(literal.group(1));
        } else if (!regex.pathRegex().contains(".") && source.database() != null) {
            // The table name only, in the database of the url
            databases.add(source.database());
            tableOnly = true;
        } else {
            for (BrowseNode node : list(connection, "")) {
                databases.add(node.path());
            }
        }
        for (String database : databases) {
            for (BrowseNode table : list(connection, database)) {
                String name = table.path().substring(table.path().indexOf('.') + 1);
                if (path.matcher(tableOnly ? name : table.path()).matches()) {
                    tables.add(new TableId(database, null, name));
                }
            }
        }
        return tables;
    }

    /**
     * PostgreSQL: the database is fixed by the connection, the schemas then their tables are matched as
     * database.schema.table.
     */
    private List<TableId> postgresTables(SeatunnelConnection connection, PluginEnd source, DeclaredObject regex,
                                         Pattern path) throws Exception {
        Set<String> databases = new LinkedHashSet<>();
        Matcher literal = LITERAL_DATABASE.matcher(regex.pathRegex());
        if (literal.find()) {
            databases.add(literal.group(1));
        }
        if (source.database() != null) {
            databases.add(source.database());
        }
        if (!connection.param("database").isEmpty()) {
            databases.add(connection.param("database"));
        }
        if (regex.databaseRegex() != null) {
            Pattern database = Pattern.compile(regex.databaseRegex());
            databases.removeIf(name -> !database.matcher(name).matches());
        }
        List<TableId> tables = new ArrayList<>();
        for (String database : databases) {
            Map<String, String> params = new LinkedHashMap<>(connection.params());
            params.put("database", database);
            SeatunnelConnection inDatabase = new SeatunnelConnection(connection.key(), connection.name(),
                    connection.type(), params, connection.secrets());
            for (BrowseNode schema : list(inDatabase, "")) {
                for (BrowseNode table : list(inDatabase, schema.path())) {
                    String tableName = table.path().substring(table.path().indexOf('.') + 1);
                    if (path.matcher(database + "." + schema.path() + "." + tableName).matches()) {
                        tables.add(new TableId(database, schema.path(), tableName));
                    }
                }
            }
        }
        return tables;
    }

    private List<BrowseNode> list(SeatunnelConnection connection, String parent) throws Exception {
        String key = connection.type() + "|" + connection.key() + "|" + address(connection) + "|"
                + connection.param("database") + "|" + connection.param("username") + "|" + parent;
        if (lists.containsKey(key)) {
            return lists.get(key);
        }
        if (failures.containsKey(key)) {
            throw new IllegalStateException(failures.get(key));
        }
        if (++listCount > MAX_LISTS) {
            throw new IllegalStateException("too many databases or schemas to list, at most " + MAX_LISTS
                    + " per refresh");
        }
        try {
            List<BrowseNode> nodes = lister.list(connection, parent);
            lists.put(key, nodes);
            return nodes;
        } catch (Exception e) {
            failures.put(key, message(e));
            throw e;
        }
    }

    /**
     * @return why the connection written in the config can not be used, or null
     */
    private String inlineError(PluginEnd source) {
        Optional<ConnectionType> type = ConnectionType.of(source.category());
        if (!type.isPresent() || !(type.get() == ConnectionType.KAFKA || type.get() == ConnectionType.MYSQL
                || type.get() == ConnectionType.POSTGRESQL || type.get() == ConnectionType.CLICKHOUSE)) {
            return "the objects of " + source.category() + " can not be listed";
        }
        if (source.address().isEmpty() || source.address().contains("${")) {
            return "the address is a task parameter or missing, register the connection in the security center";
        }
        String password = type.get() == ConnectionType.KAFKA ? jaas(source, JAAS_PASSWORD) : password(source);
        if (password != null && password.contains("${")) {
            return "the connection is not registered and its password is a parameter, register it in the security "
                    + "center (安全中心 -> SeaTunnel 配置) to expand the regular expression";
        }
        for (String entry : source.address().split(",")) {
            String host = entry.startsWith("[") ? entry.substring(1, entry.indexOf(']'))
                    : entry.contains(":") ? entry.substring(0, entry.lastIndexOf(':')) : entry;
            String denied = hostGuard.checkAddress(host);
            if (denied != null) {
                return denied;
            }
        }
        return null;
    }

    /**
     * The connection written in the config of the plugin.
     */
    private static SeatunnelConnection inline(PluginEnd source) {
        ConnectionType type = ConnectionType.of(source.category()).get();
        Map<String, String> params = new LinkedHashMap<>();
        Map<String, String> secrets = new LinkedHashMap<>();
        if (type == ConnectionType.KAFKA) {
            params.put("bootstrap_servers", source.address());
            putIfPresent(params, "security_protocol", source.options().get("kafka.config.security.protocol"));
            putIfPresent(params, "sasl_mechanism", source.options().get("kafka.config.sasl.mechanism"));
            putIfPresent(params, "sasl_username", jaas(source, JAAS_USERNAME));
            putIfPresent(secrets, "sasl_password", jaas(source, JAAS_PASSWORD));
        } else {
            String first = source.address().split(",")[0];
            int colon = first.lastIndexOf(':');
            params.put("host", colon > 0 ? first.substring(0, colon) : first);
            params.put("port", colon > 0 ? first.substring(colon + 1) : "");
            putIfPresent(params, "database", source.database() == null && type == ConnectionType.POSTGRESQL
                    ? "postgres"
                    : source.database());
            putIfPresent(params, "username", user(source));
            putIfPresent(secrets, "password", password(source));
        }
        return new SeatunnelConnection("inline", "connection of the config", type, params, secrets);
    }

    private static String user(PluginEnd end) {
        String user = end.options().get("user");
        if (user == null) {
            user = end.options().get("username");
        }
        return user == null ? jaas(end, JAAS_USERNAME) : user;
    }

    private static String password(PluginEnd end) {
        return end.options().get("password");
    }

    private static String jaas(PluginEnd end, Pattern pattern) {
        String jaas = end.options().get("kafka.config.sasl.jaas.config");
        if (jaas == null) {
            return null;
        }
        Matcher matcher = pattern.matcher(jaas);
        return matcher.find() ? matcher.group(1) : null;
    }

    private static void putIfPresent(Map<String, String> map, String key, String value) {
        if (value != null && !value.isEmpty()) {
            map.put(key, value);
        }
    }

    static String message(Throwable e) {
        Throwable cause = e;
        while (cause.getCause() != null && cause.getCause() != cause) {
            cause = cause.getCause();
        }
        if (cause instanceof ClassNotFoundException || cause instanceof NoClassDefFoundError) {
            return "the class " + cause.getMessage() + " is not found, add the JDBC driver jar to the libs of the "
                    + "api-server";
        }
        String message = cause.getMessage() == null ? cause.getClass().getSimpleName() : cause.getMessage();
        return message.length() > 300 ? message.substring(0, 300) + "..." : message;
    }
}
