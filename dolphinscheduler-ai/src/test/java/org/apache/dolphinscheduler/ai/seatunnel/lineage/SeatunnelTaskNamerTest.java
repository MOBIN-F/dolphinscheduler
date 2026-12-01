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

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

public class SeatunnelTaskNamerTest {

    @Test
    public void testHttpToConsole() {
        String config = "env {\n  job.mode = \"BATCH\"\n}\nsource {\n  Http {\n"
                + "    url = \"https://api.open-meteo.com/v1/forecast\"\n    method = \"GET\"\n  }\n}\n"
                + "sink {\n  Console {\n  }\n}";
        Assertions.assertEquals("http_open_meteo_forecast_console", SeatunnelTaskNamer.name(config));
    }

    @Test
    public void testJdbcToDatabricks() {
        String config = "source { Jdbc { url = \"jdbc:mysql://m1:3306/shop\", table_path = \"shop.orders\" } }\n"
                + "sink { Jdbc {\n url = \"jdbc:databricks://dbc-1.cloud.databricks.com:443/default;httpPath=/sql/1;"
                + "AuthMech=3;UID=token;PWD=${stconn.dbx.token}\"\n database = \"main\"\n table = \"sales.orders\" } }";
        Assertions.assertEquals("mysql_orders_databricks", SeatunnelTaskNamer.name(config));
    }

    @Test
    public void testCdcStreaming() {
        String tables = "env { job.mode = \"STREAMING\" }\nsource { MySQL-CDC {\n"
                + " base-url = \"jdbc:mysql://cdc-db:3306/shop\"\n"
                + " table-names = [\"shop.orders\", \"shop.users\", \"shop.items\"] } }\n"
                + "sink { Kafka { bootstrap.servers = \"k1:9092\", topic = \"shop_cdc\" } }";
        Assertions.assertEquals("mysqlcdc_shop_cdc_kafka", SeatunnelTaskNamer.name(tables));
        String pattern =
                "env { job.mode = STREAMING }\nsource { MySQL-CDC {\n base-url = \"jdbc:mysql://cdc-db:3306\"\n"
                        + " database-pattern = \"shop_.*\"\n table-pattern = \"shop_.*\\\\.order_.*\" } }\n"
                        + "sink { Jdbc { url = \"jdbc:mysql://dw:3306/dw\", table = \"${table_name}\" } }";
        Assertions.assertEquals("mysqlcdc_order_x_mysql", SeatunnelTaskNamer.name(pattern));
    }

    @Test
    public void testKafkaPatternToS3() {
        String config = "source { Kafka { bootstrap.servers = \"k1:9092\", topic = \"orders.*\", pattern = true } }\n"
                + "sink { S3File { bucket = \"s3a://lake\", path = \"/ods/orders/\" } }";
        Assertions.assertEquals("kafka_orders_s3", SeatunnelTaskNamer.name(config));
    }

    @Test
    public void testWebSocket() {
        String config = "source { WebSocket {\n url = \"wss://data-stream.binance.vision/ws\"\n"
                + " open_messages = [\"${stconn.ws.auth_message}\", "
                + "\"{\\\"method\\\":\\\"SUBSCRIBE\\\",\\\"params\\\":[\\\"btcusdt@trade\\\"]}\"] } }\n"
                + "sink { Jdbc { url = \"jdbc:mysql://db:3306/dw\", table = \"trades\" } }";
        Assertions.assertEquals("ws_trades_mysql", SeatunnelTaskNamer.name(config));
        Assertions.assertEquals("ws_feed_stream_console", SeatunnelTaskNamer.name(
                "source { WebSocket { url = \"ws://feed.local:8080/stream\" } }\nsink { Console {} }"));
    }

    @Test
    public void testParameterAndSeveralPlugins() {
        // The object of a parameter is not known
        String config = "source { Jdbc { url = \"jdbc:mysql://m1:3306/shop\", table_path = \"shop.${table}\" } }\n"
                + "sink { Console {} }\nsink { Console {} }";
        Assertions.assertEquals("mysql_console_2sink", SeatunnelTaskNamer.name(config));
        Assertions.assertEquals("fakesource_console",
                SeatunnelTaskNamer.name("source { FakeSource {} }\nsink { Console {} }"));
    }

    @Test
    public void testLongNamesAreShortened() {
        String config = "source { Jdbc { url = \"jdbc:mysql://m1:3306/shop\", "
                + "table_path = \"shop.customer_order_line_items_with_discounts_archive\" } }\n"
                + "sink { Jdbc { url = \"jdbc:postgresql://pg:5432/dw\", "
                + "table = \"ods.customer_order_line_items_with_discounts_history\" } }";
        String name = SeatunnelTaskNamer.name(config);
        Assertions.assertTrue(name.length() <= SeatunnelTaskNamer.MAX_LENGTH, name);
        Assertions.assertTrue(name.startsWith("mysql_customer_order_line_items") && name.endsWith("_postgresql"), name);
        Assertions.assertTrue(name.matches("[a-z0-9_]+") && !name.contains("__"), name);
        // The same config always gets the same name
        Assertions.assertEquals(name, SeatunnelTaskNamer.name(config));
    }

    @Test
    public void testNoName() {
        Assertions.assertNull(SeatunnelTaskNamer.name(""));
        Assertions.assertNull(SeatunnelTaskNamer.name("source { Jdbc {"));
        Assertions.assertNull(SeatunnelTaskNamer.name("source { FakeSource {} }"));
    }

    @Test
    public void testPostgresCdc() {
        String config = "env { job.mode = \"STREAMING\" }\nsource { Postgres-CDC {\n"
                + " base-url = \"jdbc:postgresql://pg:5432/dw\"\n table-names = [\"dw.public.orders\"] } }\n"
                + "sink { Jdbc { url = \"jdbc:mysql://db:3306/dw\", table = \"orders\" } }";
        Assertions.assertEquals("postgrescdc_orders_mysql", SeatunnelTaskNamer.name(config));
        ParsedJob job = SeatunnelLineageParser.parse(config);
        Assertions.assertEquals("POSTGRESQL", job.sources().get(0).category());
        Assertions.assertEquals("orders", job.sources().get(0).objects().get(0).table().table());
        Assertions.assertEquals("public", job.sources().get(0).objects().get(0).table().schema());
    }

    @Test
    public void testSourceSinkTableSink() throws Exception {
        // <source>_<sink table>_<sink>
        String config = "env { job.mode = \"STREAMING\" }\n"
                + "source { Kafka { bootstrap.servers = \"k1:9096\", topic = \"mt4_trade_record\", format = json } }\n"
                + "sink { Jdbc { url = \"jdbc:postgresql://pg:5432/dw\", generate_sink_sql = true, database = dw, "
                + "table = \"public.mt4_trades\" } }";
        Assertions.assertEquals("kafka_mt4_trades_postgresql", SeatunnelTaskNamer.name(config));
        // the table of the INSERT of a custom query
        String custom;
        try (java.io.InputStream in = SeatunnelTaskNamerTest.class.getResourceAsStream("/lineage/mt4-trades.conf")) {
            custom = new String(in.readAllBytes(), java.nio.charset.StandardCharsets.UTF_8);
        }
        Assertions.assertEquals("kafka_mt4_trades_test_1029_postgresql", SeatunnelTaskNamer.name(custom));
    }
}
