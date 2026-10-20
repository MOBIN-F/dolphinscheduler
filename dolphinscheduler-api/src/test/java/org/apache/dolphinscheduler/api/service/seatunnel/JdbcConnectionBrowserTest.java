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
import org.apache.dolphinscheduler.ai.connection.ConnectionType;
import org.apache.dolphinscheduler.ai.connection.SeatunnelConnection;

import java.sql.SQLException;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

public class JdbcConnectionBrowserTest {

    private static SeatunnelConnection databricks() {
        Map<String, String> params = new HashMap<>();
        params.put("host", "dbc-1.cloud.databricks.com");
        params.put("http_path", "/sql/1.0/warehouses/abc");
        params.put("catalog", "main");
        return new SeatunnelConnection("dbx", "Databricks", ConnectionType.DATABRICKS, params,
                Collections.singletonMap("token", "dapi-x"));
    }

    @Test
    public void testDatabricksDriverNotConfigured() {
        AiProperties properties = new AiProperties();
        JdbcConnectionBrowser browser = new JdbcConnectionBrowser(properties);
        Assertions.assertTrue(browser.supports(ConnectionType.DATABRICKS));
        // Not in the libs of the api-server
        SQLException missing = Assertions.assertThrows(SQLException.class, () -> browser.test(databricks()));
        Assertions.assertTrue(missing.getMessage().contains("ai.connection.databricks-driver"), missing.getMessage());

        properties.getConnection().setDatabricksDriver("/no/such/databricks-jdbc-3.4.3.jar");
        SQLException notFound = Assertions.assertThrows(SQLException.class,
                () -> new JdbcConnectionBrowser(properties).test(databricks()));
        Assertions.assertTrue(notFound.getMessage().contains("is not found"), notFound.getMessage());
    }
}
