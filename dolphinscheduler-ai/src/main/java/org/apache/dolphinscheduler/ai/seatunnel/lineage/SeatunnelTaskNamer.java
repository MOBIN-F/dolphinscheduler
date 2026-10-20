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
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * The name of a SeaTunnel task from its config, the same config always gets the same name:
 * {@code <source type>_<source object>_to_<sink type>_<sink object>[_stream]}, lower case, letters, digits and
 * underscores only, e.g. {@code mysql_orders_to_databricks_orders} or {@code http_open_meteo_forecast_to_console}.
 */
public final class SeatunnelTaskNamer {

    public static final int MAX_LENGTH = 64;
    private static final int MIN_OBJECT_LENGTH = 4;
    private static final Pattern JOB_MODE = Pattern.compile("(?m)\\bjob\\.mode\\s*[=:]\\s*\"?([A-Za-z]+)");
    /**
     * The first string of a JSON array, e.g. the stream of {@code {"method":"SUBSCRIBE","params":["btcusdt@trade"]}}
     */
    private static final Pattern FIRST_PARAM = Pattern.compile("\\[\\s*\"([^\"]+)\"");
    /**
     * Where the fixed prefix of a regular expression ends, a dot followed by a quantifier is not a separator
     */
    private static final Pattern REGEX_CHARS = Pattern.compile("\\.[*+?{]|[*+?\\[\\](){}|^$]");

    private SeatunnelTaskNamer() {
    }

    /**
     * @return the name, null when the config has no source or sink
     */
    public static String name(String configText) {
        ParsedJob job = SeatunnelLineageParser.parse(configText);
        if (job.error() != null || job.sources().isEmpty() || job.sinks().isEmpty()) {
            return null;
        }
        String sourceType = type(job.sources().get(0)) + count(job.sources().size(), "src");
        String sinkType = type(job.sinks().get(0)) + count(job.sinks().size(), "sink");
        String sourceObject = sourceObject(job.sources().get(0));
        String sinkObject = sinkObject(job.sinks().get(0));
        Matcher mode = JOB_MODE.matcher(configText);
        String suffix = mode.find() && mode.group(1).equalsIgnoreCase("STREAMING") ? "_stream" : "";
        // The objects are shortened first, the types are kept
        while (length(sourceType, sourceObject, sinkType, sinkObject, suffix) > MAX_LENGTH) {
            if (sourceObject.length() >= sinkObject.length() && sourceObject.length() > MIN_OBJECT_LENGTH) {
                sourceObject = trim(sourceObject.substring(0, sourceObject.length() - 1));
            } else if (sinkObject.length() > MIN_OBJECT_LENGTH) {
                sinkObject = trim(sinkObject.substring(0, sinkObject.length() - 1));
            } else {
                break;
            }
        }
        String name = join(sourceType, sourceObject) + "_to_" + join(sinkType, sinkObject) + suffix;
        return name.length() > MAX_LENGTH ? trim(name.substring(0, MAX_LENGTH)) : name;
    }

    /**
     * E.g. mysql (Jdbc with a MySQL url), mysqlcdc, kafka, http, ws, s3, databricks, console
     */
    static String type(PluginEnd end) {
        String plugin = end.plugin().toLowerCase(Locale.ROOT);
        if (plugin.endsWith("-cdc")) {
            return plugin.replaceAll("[^a-z0-9]", "");
        }
        if (Addresses.WEBSOCKET.equals(end.category())) {
            return "ws";
        }
        String type = PluginEnd.OTHER.equals(end.category()) || end.category() == null ? plugin
                : end.category().toLowerCase(Locale.ROOT);
        return type.replaceAll("[^a-z0-9]", "");
    }

    private static String sourceObject(PluginEnd source) {
        List<DeclaredObject> objects = new ArrayList<>();
        for (DeclaredObject object : source.objects()) {
            if (object.mode() == LineageMode.LITERAL || object.mode() == LineageMode.SQL
                    || object.mode() == LineageMode.REGEX) {
                objects.add(object);
            }
        }
        if (objects.isEmpty()) {
            return "";
        }
        String first;
        DeclaredObject object = objects.get(0);
        if (Addresses.HTTP.equals(source.category())) {
            first = httpObject(source.options().get("url"));
        } else if (Addresses.WEBSOCKET.equals(source.category())) {
            first = webSocketObject(object.table().table(), source.options().get("url"));
        } else if (object.mode() == LineageMode.REGEX) {
            first = regexObject(object.pathRegex());
        } else {
            first = lastPart(object.table().table());
        }
        first = clean(first);
        return objects.size() > 1 ? join(first, objects.size() + "tables") : first;
    }

    private static String sinkObject(PluginEnd sink) {
        SinkTarget target = sink.target();
        if (target == null || target.object() == null || target.object().contains("${")) {
            return "";
        }
        return clean(lastPart(target.object().replaceAll("/+$", "")));
    }

    /**
     * The host without api., www. and the top-level domain, and the last segment of the path:
     * {@code https://api.open-meteo.com/v1/forecast} is {@code open_meteo_forecast}
     */
    static String httpObject(String url) {
        if (url == null || url.contains("${")) {
            return "";
        }
        try {
            URI uri = URI.create(url.trim());
            String host = uri.getHost() == null ? "" : uri.getHost().toLowerCase(Locale.ROOT);
            host = host.replaceFirst("^(api|www)\\.", "");
            if (!host.matches("[0-9.]+") && host.contains(".")) {
                host = host.substring(0, host.lastIndexOf('.'));
            }
            String path = uri.getPath() == null ? "" : uri.getPath().replaceAll("/+$", "");
            String segment = path.isEmpty() ? "" : path.substring(path.lastIndexOf('/') + 1);
            return join(clean(host), clean(segment));
        } catch (IllegalArgumentException e) {
            return "";
        }
    }

    /**
     * The first parameter of the subscription message, e.g. btcusdt@trade, or the host
     */
    static String webSocketObject(String message, String url) {
        Matcher matcher = FIRST_PARAM.matcher(message == null ? "" : message);
        if (matcher.find()) {
            return matcher.group(1);
        }
        return httpObject(url);
    }

    /**
     * The fixed prefix of the expression and {@code x}: {@code shop.order_.*} is {@code order_x}
     */
    static String regexObject(String regex) {
        if (regex == null) {
            return "";
        }
        // An escaped dot separates the database and the table, e.g. shop_.*\.order_.*
        String text = regex.contains("\\.") ? regex.substring(regex.lastIndexOf("\\.") + 2) : regex;
        Matcher matcher = REGEX_CHARS.matcher(text);
        String prefix = matcher.find() ? text.substring(0, matcher.start()) : text;
        prefix = clean(lastPart(prefix.replace("\\", "")));
        return join(prefix, "x");
    }

    private static String lastPart(String path) {
        String value = path == null ? "" : path;
        int slash = value.lastIndexOf('/');
        if (slash >= 0) {
            value = value.substring(slash + 1);
        }
        int dot = value.lastIndexOf('.');
        return dot >= 0 ? value.substring(dot + 1) : value;
    }

    private static String count(int size, String unit) {
        return size > 1 ? "_" + size + unit : "";
    }

    /**
     * Lower case, the other characters than letters and digits are underscores
     */
    static String clean(String value) {
        return trim(value.toLowerCase(Locale.ROOT).replaceAll("[^a-z0-9]+", "_"));
    }

    private static String trim(String value) {
        return value.replaceAll("^_+|_+$", "");
    }

    private static String join(String first, String second) {
        return second.isEmpty() ? first : first.isEmpty() ? second : first + "_" + second;
    }

    private static int length(String sourceType, String sourceObject, String sinkType, String sinkObject,
                              String suffix) {
        return join(sourceType, sourceObject).length() + "_to_".length() + join(sinkType, sinkObject).length()
                + suffix.length();
    }
}
