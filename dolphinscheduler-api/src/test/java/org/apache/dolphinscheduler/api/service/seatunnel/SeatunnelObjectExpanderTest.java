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
import org.apache.dolphinscheduler.ai.seatunnel.lineage.DeclaredObject;
import org.apache.dolphinscheduler.ai.seatunnel.lineage.ParsedJob;
import org.apache.dolphinscheduler.ai.seatunnel.lineage.PluginEnd;
import org.apache.dolphinscheduler.ai.seatunnel.lineage.SeatunnelLineageParser;
import org.apache.dolphinscheduler.ai.seatunnel.lineage.TableId;
import org.apache.dolphinscheduler.ai.security.HostGuard;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

public class SeatunnelObjectExpanderTest {

    private final List<String> calls = new ArrayList<>();
    private final Map<String, List<String>> children = new HashMap<>();

    private SeatunnelObjectExpander expander(SeatunnelConnection... registered) {
        return new SeatunnelObjectExpander(Arrays.asList(registered), (connection, parent) -> {
            String key = connection.type() + ":" + connection.param("database") + ":" + parent;
            calls.add(key);
            if (!children.containsKey(key)) {
                throw new IllegalStateException("Connection refused");
            }
            return children.get(key).stream().map(path -> new BrowseNode(path, path, true))
                    .collect(Collectors.toList());
        }, new HostGuard(Collections.emptyList(), true));
    }

    private static PluginEnd source(String config) {
        ParsedJob job = SeatunnelLineageParser.parse(config + "\nsink { Console {} }");
        Assertions.assertNull(job.error());
        return job.sources().get(0);
    }

    private static List<String> paths(SeatunnelObjectExpander.Expansion expansion) {
        Assertions.assertNull(expansion.error, expansion.error);
        return expansion.tables.stream().map(TableId::path).collect(Collectors.toList());
    }

    private static SeatunnelConnection kafka(String key, String servers) {
        Map<String, String> params = new HashMap<>();
        params.put("bootstrap_servers", servers);
        return new SeatunnelConnection(key, key, ConnectionType.KAFKA, params, Collections.emptyMap());
    }

    @Test
    public void testKafkaPatternWithRegisteredConnectionByAddress() {
        children.put("KAFKA::", Arrays.asList("orders_2024", "orders_2025", "refunds"));
        SeatunnelObjectExpander expander = expander(kafka("kafka_prod", "b2:9092,b1:9092"));
        PluginEnd source = source("source { Kafka { bootstrap.servers = \"b1:9092,b2:9092\"\n"
                + " topic = \"orders_.*\", pattern = true } }");
        DeclaredObject regex = source.objects().get(0);
        Assertions.assertEquals("kafka_prod", expander.registeredOf(source).get().key());
        Assertions.assertEquals(Arrays.asList("orders_2024", "orders_2025"), paths(expander.expand(source, regex)));
        // Cached for the refresh
        expander.expand(source, regex);
        Assertions.assertEquals(1, calls.size());
    }

    @Test
    public void testMysqlRegexWithLiteralDatabaseAndDatabasePattern() {
        Map<String, String> params = new HashMap<>();
        params.put("host", "db");
        params.put("port", "3306");
        params.put("username", "etl");
        SeatunnelConnection mysql = new SeatunnelConnection("mysql_shop", "shop", ConnectionType.MYSQL, params,
                Collections.singletonMap("password", "x"));
        children.put("MYSQL::", Arrays.asList("shop", "shop_bak", "crm"));
        children.put("MYSQL::shop", Arrays.asList("shop.order_2024", "shop.order_item", "shop.users"));
        children.put("MYSQL::shop_bak", Collections.singletonList("shop_bak.order_old"));
        SeatunnelObjectExpander expander = expander(mysql);

        PluginEnd jdbc = source("source { Jdbc { url = \"jdbc:mysql://db:3306/shop\"\n user = \"etl\"\n"
                + " password = \"${stconn.mysql_shop.password}\"\n use_regex = true\n"
                + " table_path = \"shop\\\\.order_.*\" } }");
        Assertions.assertEquals(Arrays.asList("shop.order_2024", "shop.order_item"),
                paths(expander.expand(jdbc, jdbc.objects().get(0))));
        Assertions.assertFalse(calls.contains("MYSQL::"), "the database is known, not listed");

        PluginEnd cdc = source("source { MySQL-CDC { base-url = \"jdbc:mysql://db:3306\"\n"
                + " database-pattern = \"shop.*\"\n table-pattern = \".*\\\\.order_.*\" } }");
        Assertions.assertEquals(Arrays.asList("shop.order_2024", "shop.order_item", "shop_bak.order_old"),
                paths(expander.expand(cdc, cdc.objects().get(0))));
    }

    @Test
    public void testPostgresSchemas() {
        Map<String, String> params = new HashMap<>();
        params.put("host", "pg");
        params.put("port", "5432");
        params.put("database", "erp");
        params.put("username", "etl");
        SeatunnelConnection pg = new SeatunnelConnection("pg_erp", "erp", ConnectionType.POSTGRESQL, params,
                Collections.singletonMap("password", "x"));
        children.put("POSTGRESQL:erp:", Arrays.asList("public", "sales"));
        children.put("POSTGRESQL:erp:public", Arrays.asList("public.users", "public.logs"));
        children.put("POSTGRESQL:erp:sales", Collections.singletonList("sales.orders"));
        SeatunnelObjectExpander expander = expander(pg);
        PluginEnd source = source("source { Jdbc { url = \"jdbc:postgresql://pg/erp\"\n use_regex = true\n"
                + " table_path = \"erp\\\\.(public|sales)\\\\.(users|orders)\" } }");
        Assertions.assertEquals(Arrays.asList("erp.public.users", "erp.sales.orders"),
                paths(expander.expand(source, source.objects().get(0))));
    }

    @Test
    public void testInlineConnections() {
        SeatunnelObjectExpander expander = expander();
        PluginEnd parameter = source("source { Jdbc { url = \"jdbc:mysql://db2:3306/shop\"\n user = \"etl\"\n"
                + " password = \"${db_password}\"\n use_regex = true\n table_path = \"shop.t_.*\" } }");
        String error = expander.expand(parameter, parameter.objects().get(0)).error;
        Assertions.assertTrue(error.contains("password is a parameter"), error);

        PluginEnd metadata = source("source { Kafka { bootstrap.servers = \"169.254.169.254:9092\"\n"
                + " topic = \"a.*\", pattern = true } }");
        error = expander.expand(metadata, metadata.objects().get(0)).error;
        Assertions.assertTrue(error.contains("not allowed"), error);

        // A connection written in the config, with the user and password of the config
        children.put("MYSQL:shop:shop", Collections.singletonList("shop.t_1"));
        PluginEnd plain = source("source { Jdbc { url = \"jdbc:mysql://127.0.0.1:3306/shop\"\n user = \"etl\"\n"
                + " password = \"secret\"\n use_regex = true\n table_path = \"shop.t_.*\" } }");
        Assertions.assertEquals(Collections.singletonList("shop.t_1"),
                paths(expander.expand(plain, plain.objects().get(0))));

        children.clear();
        SeatunnelObjectExpander.Expansion failed = expander().expand(plain, plain.objects().get(0));
        Assertions.assertEquals("Connection refused", failed.error);
    }
}
