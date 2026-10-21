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
import org.apache.dolphinscheduler.api.dto.seatunnel.CdcCheckItem;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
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

    /**
     * A connection answering each query with one row of the given values, SHOW GRANTS with the grants
     */
    private static Connection database(Map<String, Object[]> answers, String... grants) throws SQLException {
        Connection jdbc = Mockito.mock(Connection.class);
        Statement statement = Mockito.mock(Statement.class);
        Mockito.when(jdbc.createStatement()).thenReturn(statement);
        Mockito.when(statement.executeQuery(Mockito.anyString())).thenAnswer(invocation -> {
            String sql = invocation.getArgument(0);
            ResultSet rows = Mockito.mock(ResultSet.class);
            if (sql.startsWith("SHOW GRANTS")) {
                int[] index = {-1};
                Mockito.when(rows.next()).thenAnswer(next -> ++index[0] < grants.length);
                Mockito.when(rows.getString(1)).thenAnswer(get -> grants[index[0]]);
                return rows;
            }
            Object[] values = answers.entrySet().stream().filter(entry -> sql.contains(entry.getKey()))
                    .findFirst().get().getValue();
            Mockito.when(rows.next()).thenReturn(true);
            for (int i = 0; i < values.length; i++) {
                Object value = values[i];
                Mockito.when(rows.getString(i + 1)).thenReturn(String.valueOf(value));
                if (value instanceof Boolean) {
                    Mockito.when(rows.getBoolean(i + 1)).thenReturn((Boolean) value);
                }
                if (value instanceof Integer) {
                    Mockito.when(rows.getInt(i + 1)).thenReturn((Integer) value);
                }
            }
            return rows;
        });
        return jdbc;
    }

    private static String levels(List<CdcCheckItem> items) {
        StringBuilder text = new StringBuilder();
        items.forEach(item -> text.append(item.getItem()).append('=').append(item.getLevel()).append(' '));
        return text.toString().trim();
    }

    @Test
    public void testMysqlCdcCheck() throws SQLException {
        SeatunnelConnection mysql = new SeatunnelConnection("m", "MySQL", ConnectionType.MYSQL,
                Collections.singletonMap("username", "cdc"), Collections.emptyMap());
        Map<String, Object[]> ready = new HashMap<>();
        ready.put("@@log_bin", new Object[]{"1", "ROW", "FULL", "SYSTEM", "CST"});
        Assertions.assertEquals("log_bin=ok binlog_format=ok binlog_row_image=ok replication_grant=ok time_zone=ok",
                levels(JdbcConnectionBrowser.mysqlCdcCheck(database(ready,
                        "GRANT SELECT, REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO `cdc`@`%`"), mysql)));

        Map<String, Object[]> missing = new HashMap<>();
        missing.put("@@log_bin", new Object[]{"0", "STATEMENT", "MINIMAL", "+00:00", "UTC"});
        List<CdcCheckItem> items = JdbcConnectionBrowser.mysqlCdcCheck(database(missing,
                "GRANT SELECT ON `shop`.* TO `cdc`@`%`"), mysql);
        Assertions.assertEquals("log_bin=error binlog_format=error binlog_row_image=error replication_grant=error "
                + "time_zone=warning", levels(items));
        Assertions.assertEquals("REPLICATION SLAVE, REPLICATION CLIENT", items.get(3).getValue());
        Assertions.assertTrue(items.get(3).getHint().contains("REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO 'cdc'"));
        Assertions.assertEquals("+00:00", items.get(4).getValue());
    }

    @Test
    public void testPostgresCdcCheck() throws SQLException {
        SeatunnelConnection pg = new SeatunnelConnection("pg", "PG", ConnectionType.POSTGRESQL,
                Collections.singletonMap("username", "cdc"), Collections.emptyMap());
        Map<String, Object[]> ready = new HashMap<>();
        ready.put("wal_level", new Object[]{"logical"});
        ready.put("pg_roles", new Object[]{true, false});
        ready.put("pg_replication_slots", new Object[]{1, 10});
        ready.put("pg_publication", new Object[]{1});
        Assertions.assertEquals("wal_level=ok replication_role=ok replication_slots=ok publication=ok",
                levels(JdbcConnectionBrowser.postgresCdcCheck(database(ready), pg)));

        Map<String, Object[]> missing = new HashMap<>();
        missing.put("wal_level", new Object[]{"replica"});
        missing.put("pg_roles", new Object[]{false, false});
        missing.put("pg_replication_slots", new Object[]{10, 10});
        missing.put("pg_publication", new Object[]{0});
        List<CdcCheckItem> items = JdbcConnectionBrowser.postgresCdcCheck(database(missing), pg);
        Assertions.assertEquals("wal_level=error replication_role=error replication_slots=error publication=error",
                levels(items));
        Assertions.assertEquals("ALTER ROLE \"cdc\" REPLICATION", items.get(1).getHint());
    }
}
