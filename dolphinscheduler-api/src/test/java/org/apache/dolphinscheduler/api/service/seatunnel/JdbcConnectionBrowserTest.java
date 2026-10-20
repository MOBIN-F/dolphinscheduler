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

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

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

    @Test
    public void testHasDefault() throws SQLException {
        ResultSet plain = Mockito.mock(ResultSet.class);
        Mockito.when(plain.getString("IS_AUTOINCREMENT")).thenReturn("NO");
        Assertions.assertFalse(JdbcConnectionBrowser.hasDefault(plain));

        ResultSet withDefault = Mockito.mock(ResultSet.class);
        Mockito.when(withDefault.getString("COLUMN_DEF")).thenReturn("0");
        Assertions.assertTrue(JdbcConnectionBrowser.hasDefault(withDefault));

        ResultSet autoIncrement = Mockito.mock(ResultSet.class);
        Mockito.when(autoIncrement.getString("IS_AUTOINCREMENT")).thenReturn("YES");
        Assertions.assertTrue(JdbcConnectionBrowser.hasDefault(autoIncrement));

        // A driver without the column
        ResultSet old = Mockito.mock(ResultSet.class);
        Mockito.when(old.getString("IS_GENERATEDCOLUMN")).thenThrow(new SQLException("no column"));
        Assertions.assertFalse(JdbcConnectionBrowser.hasDefault(old));
    }

    @Test
    public void testRowCount() throws SQLException {
        Connection jdbc = Mockito.mock(Connection.class);
        PreparedStatement statement = Mockito.mock(PreparedStatement.class);
        ResultSet rows = Mockito.mock(ResultSet.class);
        Mockito.when(jdbc.prepareStatement(Mockito.anyString())).thenReturn(statement);
        Mockito.when(statement.executeQuery()).thenReturn(rows);
        Mockito.when(rows.next()).thenReturn(true);
        Mockito.when(rows.getLong(1)).thenReturn(1200L);
        Assertions.assertEquals(1200L, JdbcConnectionBrowser.rowCount(ConnectionType.MYSQL, jdbc, "dw", "orders"));
        // Never analyzed by PostgreSQL
        Mockito.when(rows.getLong(1)).thenReturn(-1L);
        Assertions.assertNull(JdbcConnectionBrowser.rowCount(ConnectionType.POSTGRESQL, jdbc, "public", "orders"));
        // No permission on the statistics, or not supported
        Mockito.when(jdbc.prepareStatement(Mockito.anyString())).thenThrow(new SQLException("denied"));
        Assertions.assertNull(JdbcConnectionBrowser.rowCount(ConnectionType.MYSQL, jdbc, "dw", "orders"));
        Assertions.assertNull(JdbcConnectionBrowser.rowCount(ConnectionType.DATABRICKS, jdbc, "s", "t"));
    }
}
