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

/**
 * Builds the relations "source object -> sink object" of a parsed job: follows the routing of the plugins
 * (plugin_input / plugin_output, or the order of the plugins), applies the table transforms and replaces the
 * placeholders of the sinks such as {@code ${table_name}}.
 */
public final class SeatunnelLineage {

    private static final Pattern TABLE_PLACEHOLDER = Pattern.compile(
            "\\$\\{(database_name|schema_name|table_name|schema_full_name|table_full_name)}");
    private static final int MAX_DEPTH = 50;

    private SeatunnelLineage() {
    }

    /**
     * A source reaching a sink through transforms.
     */
    private record Route(int source, List<TableTransform> transforms) {
    }

    /**
     * @param resolved the objects of each source (same order as {@link ParsedJob#sources()}) once the regular
     *                 expressions are expanded
     */
    public static List<Relation> relations(ParsedJob job, List<List<ResolvedObject>> resolved) {
        List<Relation> relations = new ArrayList<>();
        boolean[] reached = new boolean[job.sources().size()];
        for (PluginEnd sink : job.sinks()) {
            for (Route route : routes(job, sink.inputs(), job.transforms().size(), 0)) {
                reached[route.source()] = true;
                PluginEnd source = job.sources().get(route.source());
                for (ResolvedObject object : objects(resolved, route.source())) {
                    TableId table = object.table() != null && object.routable() ? object.table() : null;
                    boolean filtered = false;
                    for (TableTransform transform : route.transforms()) {
                        if (table == null) {
                            break;
                        }
                        Optional<TableId> transformed = transform.apply(table);
                        if (transformed.isEmpty()) {
                            filtered = true;
                            break;
                        }
                        table = transformed.get();
                    }
                    if (!filtered) {
                        relations.add(new Relation(sourceSide(source, object), sinkSide(sink, table),
                                object.stale(), unexpanded(object)));
                    }
                }
            }
        }
        // A source written nowhere known is still shown
        for (int i = 0; i < job.sources().size(); i++) {
            if (!reached[i]) {
                PluginEnd source = job.sources().get(i);
                for (ResolvedObject object : objects(resolved, i)) {
                    relations.add(new Relation(sourceSide(source, object), new LineageSide(PluginEnd.OTHER, "", "",
                            null, "", "", LineageMode.UNKNOWN), object.stale(), unexpanded(object)));
                }
            }
        }
        return relations;
    }

    private static boolean unexpanded(ResolvedObject object) {
        return object.table() == null && object.mode() == LineageMode.REGEX;
    }

    private static List<ResolvedObject> objects(List<List<ResolvedObject>> resolved, int source) {
        return source < resolved.size() ? resolved.get(source) : List.of();
    }

    /**
     * @param inputs   the input labels of the plugin
     * @param position the index of the plugin in the transforms, the size of the transforms for a sink
     */
    private static List<Route> routes(ParsedJob job, List<String> inputs, int position, int depth) {
        List<Route> routes = new ArrayList<>();
        if (depth > MAX_DEPTH) {
            return routes;
        }
        if (inputs.isEmpty()) {
            // The previous plugin: the previous transform, or all the sources
            if (position > 0) {
                TableTransform previous = job.transforms().get(position - 1);
                for (Route route : routes(job, previous.inputs(), position - 1, depth + 1)) {
                    routes.add(append(route, previous));
                }
            } else {
                for (int i = 0; i < job.sources().size(); i++) {
                    routes.add(new Route(i, List.of()));
                }
            }
            return routes;
        }
        for (String label : inputs) {
            for (int i = 0; i < job.sources().size(); i++) {
                if (job.sources().get(i).outputs().contains(label)) {
                    routes.add(new Route(i, List.of()));
                }
            }
            for (int i = 0; i < job.transforms().size(); i++) {
                TableTransform transform = job.transforms().get(i);
                if (transform.outputs().contains(label)) {
                    for (Route route : routes(job, transform.inputs(), i, depth + 1)) {
                        routes.add(append(route, transform));
                    }
                }
            }
        }
        return routes;
    }

    private static Route append(Route route, TableTransform transform) {
        List<TableTransform> transforms = new ArrayList<>(route.transforms());
        transforms.add(transform);
        return new Route(route.source(), transforms);
    }

    private static LineageSide sourceSide(PluginEnd source, ResolvedObject object) {
        TableId table = object.table();
        if (table == null) {
            return new LineageSide(source.category(), source.plugin(), source.address(), source.database(),
                    object.rule(), object.rule(), object.mode());
        }
        return new LineageSide(source.category(), source.plugin(), source.address(),
                table.database() != null ? table.database() : source.database(), table.object(), object.rule(),
                object.mode());
    }

    /**
     * @param table the table flowing into the sink, null when not known
     */
    private static LineageSide sinkSide(PluginEnd sink, TableId table) {
        SinkTarget target = sink.target();
        if (target == null || target.object() == null) {
            return new LineageSide(sink.category(), sink.plugin(), sink.address(), sink.database(), sink.plugin(),
                    target == null ? sink.plugin() : target.rule(), LineageMode.UNKNOWN);
        }
        boolean placeholders = has(target.database()) || has(target.object());
        if (placeholders && table == null) {
            return new LineageSide(sink.category(), sink.plugin(), sink.address(), target.database(),
                    target.object(), target.rule(), LineageMode.UNKNOWN);
        }
        String database = render(target.database(), table);
        String object = render(target.object(), table);
        // e.g. table = "db.${table_name}" for MySQL
        if ((database == null || database.isEmpty()) && Addresses.MYSQL.equals(sink.category())
                && object.contains(".")) {
            database = object.substring(0, object.indexOf('.'));
            object = object.substring(object.indexOf('.') + 1);
        }
        LineageMode mode = object.contains("${") || (database != null && database.contains("${")) ? LineageMode.PARAM
                : LineageMode.LITERAL;
        return new LineageSide(sink.category(), sink.plugin(), sink.address(), database, object, target.rule(), mode);
    }

    private static boolean has(String template) {
        return template != null && TABLE_PLACEHOLDER.matcher(template).find();
    }

    private static String render(String template, TableId table) {
        if (template == null || table == null) {
            return template;
        }
        Matcher matcher = TABLE_PLACEHOLDER.matcher(template);
        StringBuilder result = new StringBuilder();
        while (matcher.find()) {
            String value;
            switch (matcher.group(1).toLowerCase(Locale.ROOT)) {
                case "database_name":
                    value = table.database();
                    break;
                case "schema_name":
                    value = table.schema();
                    break;
                case "schema_full_name":
                    value = table.schema() == null ? table.database() : table.database() + "." + table.schema();
                    break;
                case "table_full_name":
                    value = table.path();
                    break;
                default:
                    value = table.table();
                    break;
            }
            matcher.appendReplacement(result, Matcher.quoteReplacement(value == null ? "" : value));
        }
        matcher.appendTail(result);
        return result.toString();
    }
}
