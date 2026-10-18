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

package org.apache.dolphinscheduler.ai.seatunnel.lineage;

import java.net.URI;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.TreeSet;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * The addresses of the data sources, normalized so that the same instance written in different orders is grouped:
 * lower case {@code host:port} entries, with the default port of the category, sorted and joined by commas.
 */
public final class Addresses {

    public static final String MYSQL = "MYSQL";
    public static final String POSTGRESQL = "POSTGRESQL";
    public static final String CLICKHOUSE = "CLICKHOUSE";
    public static final String KAFKA = "KAFKA";
    public static final String HTTP = "HTTP";
    public static final String S3 = "S3";
    public static final String WEBSOCKET = "WEBSOCKET";

    private static final Map<String, Integer> DEFAULT_PORTS = Map.of(MYSQL, 3306, POSTGRESQL, 5432, CLICKHOUSE,
            8123, "ORACLE", 1521, "SQLSERVER", 1433);

    private static final Pattern JDBC = Pattern.compile("(?i)^jdbc:([a-z0-9]+)[:/]");
    private static final Pattern ORACLE_THIN = Pattern.compile("(?i)@(?://)?([^:/?;()]+)(?::(\\d+))?[:/]?([^?;]*)");
    private static final Pattern SQLSERVER_DATABASE = Pattern.compile("(?i);\\s*database(?:name)?\\s*=\\s*([^;]+)");

    private Addresses() {
    }

    /**
     * The parts of a JDBC url.
     *
     * @param database may be null
     */
    public record JdbcUrl(String category, String address, String database) {
    }

    public static JdbcUrl parseJdbcUrl(String url) {
        if (url == null || url.isBlank()) {
            return new JdbcUrl(PluginEnd.OTHER, "", null);
        }
        String text = url.trim();
        Matcher matcher = JDBC.matcher(text);
        String category = matcher.find() ? category(matcher.group(1)) : PluginEnd.OTHER;
        if ("ORACLE".equals(category) && text.contains("@")) {
            Matcher oracle = ORACLE_THIN.matcher(text);
            if (oracle.find()) {
                String host = oracle.group(1) + (oracle.group(2) == null ? "" : ":" + oracle.group(2));
                return new JdbcUrl(category, normalize(host, category), emptyToNull(oracle.group(3)));
            }
        }
        int start = text.indexOf("//");
        if (start < 0) {
            return new JdbcUrl(category, "", null);
        }
        String rest = text.substring(start + 2);
        int end = indexOfAny(rest, "/?;");
        String hosts = end < 0 ? rest : rest.substring(0, end);
        String database = null;
        if (end >= 0 && rest.charAt(end) == '/') {
            String path = rest.substring(end + 1);
            int pathEnd = indexOfAny(path, "?;");
            database = emptyToNull(pathEnd < 0 ? path : path.substring(0, pathEnd));
        }
        Matcher sqlServer = SQLSERVER_DATABASE.matcher(rest);
        if (database == null && sqlServer.find()) {
            database = sqlServer.group(1).trim();
        }
        return new JdbcUrl(category, normalize(hosts, category), database);
    }

    /**
     * @param hosts    {@code host[:port]} entries separated by commas, with or without a scheme
     * @param category used for the default port, may be null
     */
    public static String normalize(String hosts, String category) {
        if (hosts == null || hosts.isBlank()) {
            return "";
        }
        if (hosts.contains("${")) {
            // A task parameter, only known when the task runs
            return hosts.trim();
        }
        Integer defaultPort = category == null ? null : DEFAULT_PORTS.get(category);
        TreeSet<String> entries = new TreeSet<>();
        for (String entry : hosts.split(",")) {
            String host = entry.trim().replaceFirst("(?i)^[a-z][a-z0-9+._-]*://", "").replaceFirst("[/?].*$", "")
                    .replaceFirst("^[^@]*@", "").toLowerCase(Locale.ROOT);
            if (host.isEmpty()) {
                continue;
            }
            boolean hasPort = host.startsWith("[") ? host.matches("\\[.*]:\\d+") : host.matches(".*:\\d+");
            entries.add(hasPort || defaultPort == null ? host : host + ":" + defaultPort);
        }
        return String.join(",", entries);
    }

    /**
     * @return {@code host:port} of an HTTP url, the port is omitted when it is the default one
     */
    public static String ofHttpUrl(String url) {
        try {
            URI uri = URI.create(Objects.requireNonNull(url).trim());
            if (uri.getHost() == null) {
                return "";
            }
            return uri.getHost().toLowerCase(Locale.ROOT) + (uri.getPort() < 0 ? "" : ":" + uri.getPort());
        } catch (RuntimeException e) {
            return "";
        }
    }

    /**
     * @return the category of a JDBC sub protocol, e.g. mysql -> MYSQL
     */
    public static String category(String subProtocol) {
        String name = subProtocol.toLowerCase(Locale.ROOT);
        switch (name) {
            case "mysql":
            case "mariadb":
                return MYSQL;
            case "postgresql":
            case "pgsql":
                return POSTGRESQL;
            case "clickhouse":
            case "ch":
                return CLICKHOUSE;
            default:
                return name.toUpperCase(Locale.ROOT);
        }
    }

    private static int indexOfAny(String text, String characters) {
        for (int i = 0; i < text.length(); i++) {
            if (characters.indexOf(text.charAt(i)) >= 0) {
                return i;
            }
        }
        return -1;
    }

    private static String emptyToNull(String value) {
        return value == null || value.isBlank() ? null : value.trim();
    }
}
