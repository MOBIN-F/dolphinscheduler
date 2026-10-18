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

import org.apache.dolphinscheduler.ai.seatunnel.metadata.ConnectorMetadataRepository;
import org.apache.dolphinscheduler.ai.seatunnel.validation.HoconValidator;
import org.apache.dolphinscheduler.ai.seatunnel.validation.SeatunnelEngineChecker;
import org.apache.dolphinscheduler.ai.seatunnel.validation.ValidationResult;
import org.apache.dolphinscheduler.ai.security.HostGuard;

import java.time.Duration;
import java.util.Collections;
import java.util.Map;
import java.util.stream.Collectors;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;

/**
 * Samples a public WebSocket stream (the trades of Binance), run with WS_LIVE_TEST=true.
 */
public class WebSocketConnectionBrowserLiveTest {

    @Test
    public void testBinanceTrades() throws Exception {
        Assumptions.assumeTrue("true".equals(System.getenv("WS_LIVE_TEST")), "WS_LIVE_TEST is not true");
        String url = System.getenv().getOrDefault("WS_LIVE_URL", "wss://data-stream.binance.vision/ws");
        String subscription = "{\"method\":\"SUBSCRIBE\",\"params\":[\"btcusdt@trade\"],\"id\":1}";
        SeatunnelConnection connection = new SeatunnelConnection("binance", "Binance", ConnectionType.WEBSOCKET,
                Map.of("url", url, "auth_type", "NONE", "subscriptions", subscription), Map.of());
        WebSocketConnectionBrowser browser = new WebSocketConnectionBrowser(Duration.ofSeconds(10),
                new HostGuard(Collections.emptyList(), false));
        browser.test(connection);
        ObjectDescription description = browser.describe(connection, subscription);
        System.out.println(description.toPrompt());
        description.samples().stream().limit(3).forEach(System.out::println);
        Assertions.assertEquals("json", description.format());
        Assertions.assertTrue(description.fields().stream().map(DescribedField::name).collect(Collectors.toSet())
                .containsAll(java.util.Set.of("e", "s", "p", "q", "T")), description.toPrompt());
    }

    /**
     * The config of the selection is accepted by the local validation, and by SeaTunnel when SEATUNNEL_HOME_FOR_TEST
     * has the WebSocket connector (and its line in plugin-mapping.properties).
     */
    @Test
    public void testValidation() {
        String subscription = "{\"method\":\"SUBSCRIBE\",\"params\":[\"btcusdt@trade\"],\"id\":1}";
        SeatunnelConnection connection = new SeatunnelConnection("binance", "Binance", ConnectionType.WEBSOCKET,
                Map.of("url", "wss://data-stream.binance.vision/ws", "auth_type", "NONE"), Map.of());
        String block = new ConnectionSelection(ConnectionType.Role.SOURCE, connection, java.util.List.of(subscription),
                null, null, null, java.util.List.of()).toPrompt();
        String source =
                block.substring(block.indexOf("WebSocket {"), block.indexOf("```", block.indexOf("WebSocket {")))
                        .trim();
        String config = "env {\n  parallelism = 1\n  job.mode = \"BATCH\"\n}\nsource {\n"
                + source.substring(0, source.lastIndexOf('}'))
                + "  max_records = 5\n  schema { fields { e = string, s = string, p = string } }\n}\n}\n"
                + "sink {\n  Console {}\n}\n";
        ValidationResult local = new HoconValidator(ConnectorMetadataRepository.load("", "2.3.13")).validate(config);
        Assertions.assertTrue(local.valid(), local.issues() + "\n" + config);
        String home = System.getenv("SEATUNNEL_HOME_FOR_TEST");
        Assumptions.assumeTrue(home != null && !home.isEmpty(), "SEATUNNEL_HOME_FOR_TEST is not set");
        ValidationResult engine = new SeatunnelEngineChecker(home, Duration.ofSeconds(120)).check(config);
        Assertions.assertTrue(engine.valid(), engine.issues() + "\n" + config);
    }
}
