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

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Optional;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import com.typesafe.config.Config;
import com.typesafe.config.ConfigException;
import com.typesafe.config.ConfigValueType;

/**
 * A transform of a job: the ones changing the table names (TableRename, TableFilter, TableMerge) are applied to the
 * table identifiers, the others keep them.
 */
public final class TableTransform {

    private final String plugin;
    private final List<String> inputs;
    private final List<String> outputs;
    private final Config config;

    public TableTransform(String plugin, List<String> inputs, List<String> outputs, Config config) {
        this.plugin = plugin;
        this.inputs = inputs;
        this.outputs = outputs;
        this.config = config;
    }

    public String plugin() {
        return plugin;
    }

    public List<String> inputs() {
        return inputs;
    }

    public List<String> outputs() {
        return outputs;
    }

    /**
     * @return the table after the transform, empty when the transform filters it out
     */
    public Optional<TableId> apply(TableId table) {
        switch (plugin.toLowerCase(Locale.ROOT)) {
            case "tablerename":
                return Optional.of(rename(table));
            case "tablefilter":
                return included(table) ? Optional.of(table) : Optional.empty();
            case "tablemerge":
                return Optional.of(new TableId(string("database"), string("schema"),
                        Optional.ofNullable(string("table")).orElse(table.table())));
            default:
                return Optional.of(table);
        }
    }

    /**
     * As TableRenameTransform: the database and the schema change their case, the table name gets the replacements,
     * the case, then the prefix and the suffix.
     */
    private TableId rename(TableId table) {
        String name = table.table();
        for (Config replacement : configList("replacements_with_regex")) {
            String from = string(replacement, "replace_from");
            String to = Optional.ofNullable(string(replacement, "replace_to")).orElse("");
            if (from == null || from.isEmpty()) {
                continue;
            }
            boolean regex = replacement.hasPath("is_regex") && replacement.getBoolean("is_regex");
            name = regex ? name.replaceAll(from, Matcher.quoteReplacement(to)) : name.equals(from) ? to : name;
        }
        name = convertCase(name);
        String prefix = string("prefix");
        String suffix = string("suffix");
        name = (prefix == null ? "" : prefix.trim()) + name + (suffix == null ? "" : suffix.trim());
        return new TableId(convertCase(table.database()), convertCase(table.schema()), name);
    }

    private String convertCase(String name) {
        String convertCase = string("convert_case");
        if (name == null || convertCase == null) {
            return name;
        }
        return "UPPER".equalsIgnoreCase(convertCase) ? name.toUpperCase(Locale.ROOT)
                : "LOWER".equalsIgnoreCase(convertCase) ? name.toLowerCase(Locale.ROOT) : name;
    }

    private boolean included(TableId table) {
        boolean matched = matches(string("database_pattern"), table.database())
                && matches(string("schema_pattern"), table.schema())
                && matches(string("table_pattern"), table.table());
        return "EXCLUDE".equalsIgnoreCase(string("pattern_mode")) != matched;
    }

    private static boolean matches(String regex, String value) {
        if (regex == null || regex.isEmpty()) {
            return true;
        }
        try {
            return Pattern.compile(regex).matcher(value == null ? "" : value).matches();
        } catch (RuntimeException e) {
            return true;
        }
    }

    private String string(String path) {
        return string(config, path);
    }

    private static String string(Config config, String path) {
        try {
            return config.hasPath(path) ? config.getString(path) : null;
        } catch (ConfigException e) {
            return null;
        }
    }

    private List<Config> configList(String path) {
        List<Config> result = new ArrayList<>();
        try {
            if (config.hasPath(path) && config.getValue(path).valueType() == ConfigValueType.LIST) {
                result.addAll(config.getConfigList(path));
            }
        } catch (ConfigException e) {
            // Not a list of objects
        }
        return result;
    }
}
