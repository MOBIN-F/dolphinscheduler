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

package org.apache.dolphinscheduler.ai.seatunnel.agent;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import com.typesafe.config.Config;
import com.typesafe.config.ConfigFactory;

public class SqlFormatterTest {

    private static final String QUERY = "SELECT CAST(Id AS INT) AS id, CAST(Amount AS DECIMAL(10, 2)) AS amount, "
            + "CreatedAt AS created_at, Note AS note FROM orders_src where Note IS NOT NULL and channel = 'web'";

    @Test
    public void testSelectList() {
        Assertions.assertEquals("SELECT\n"
                + "  CAST(Id AS INT) AS id,\n"
                + "  CAST(Amount AS DECIMAL(10, 2)) AS amount,\n"
                + "  CreatedAt AS created_at,\n"
                + "  Note AS note\n"
                + "FROM orders_src\n"
                + "WHERE Note IS NOT NULL\n"
                + "  AND channel = 'web'", SqlFormatter.format(QUERY));
    }

    @Test
    public void testKeptAsTheyAre() {
        // The strings, the quoted identifiers and the parameters
        String sql = "select `select`, \"from\" AS f, 'a, b FROM c where x and y' AS s, concat(a, ',', b) AS ab "
                + "from t where d = '${system.biz.date}' and e = ${limit}";
        Assertions.assertEquals("SELECT\n"
                + "  `select`,\n"
                + "  \"from\" AS f,\n"
                + "  'a, b FROM c where x and y' AS s,\n"
                + "  concat(a, ',', b) AS ab\n"
                + "FROM t\n"
                + "WHERE d = '${system.biz.date}'\n"
                + "  AND e = ${limit}", SqlFormatter.format(sql));
        // Short, already on several lines, not a SELECT, a comment, unbalanced parentheses
        Assertions.assertEquals("select a from t", SqlFormatter.format("select a from t"));
        String lines = "SELECT a,\n b FROM t WHERE x = 1 AND y = 2 AND z = 3 AND w = 4 AND v = 5 AND u = 6 AND q = 7";
        Assertions.assertEquals(lines, SqlFormatter.format(lines));
        String insert = "insert into t (a, b, c, d, e, f, g) values (?, ?, ?, ?, ?, ?, ?) -- a long insert statement";
        Assertions.assertEquals(insert, SqlFormatter.format(insert));
        String comment = QUERY + " -- the web orders";
        Assertions.assertEquals(comment, SqlFormatter.format(comment));
        String broken = QUERY.replace("DECIMAL(10, 2)", "DECIMAL(10, 2");
        Assertions.assertEquals(broken, SqlFormatter.format(broken));
    }

    @Test
    public void testClauses() {
        String sql =
                "select distinct o.id, u.name, count(*) AS n from orders o left outer join users u on o.uid = u.id "
                        + "and u.active = 1 where o.ts between 1 and 2 or o.flag = 1 group by o.id, u.name having count(*) > 1 "
                        + "order by n desc limit 10 union all select id, name, 0 from archive";
        Assertions.assertEquals("SELECT DISTINCT\n"
                + "  o.id,\n"
                + "  u.name,\n"
                + "  count(*) AS n\n"
                + "FROM orders o\n"
                + "LEFT OUTER JOIN users u\n"
                + "ON o.uid = u.id\n"
                + "  AND u.active = 1\n"
                + "WHERE o.ts between 1 and 2\n"
                + "  OR o.flag = 1\n"
                + "GROUP BY o.id, u.name\n"
                + "HAVING count(*) > 1\n"
                + "ORDER BY n desc\n"
                + "LIMIT 10\n"
                + "UNION ALL\n"
                + "SELECT\n"
                + "  id,\n"
                + "  name,\n"
                + "  0\n"
                + "FROM archive", SqlFormatter.format(sql));
        // A sub query stays on its line
        String sub = "select a, (select max(b) from s where s.k = t.k and s.v > 0) AS m, c, d, e from t where a > 0";
        Assertions.assertTrue(SqlFormatter.format(sub)
                .contains("  (select max(b) from s where s.k = t.k and s.v > 0) AS m,\n"), SqlFormatter.format(sub));
    }

    @Test
    public void testFormatQueries() {
        String config = "transform {\n  Sql {\n    plugin_input = \"raw\"\n    plugin_output = \"rows\"\n"
                + "    query = \"" + QUERY + "\"\n  }\n}\n"
                + "sink {\n  Jdbc {\n    query = \"insert into t(a) values(?)\"\n  }\n}";
        String formatted = SqlFormatter.formatQueries(config);
        Assertions.assertTrue(formatted.contains("    query = \"\"\"\n      SELECT\n        CAST(Id AS INT) AS id,\n"),
                formatted);
        Assertions.assertTrue(formatted.contains("      FROM orders_src\n"), formatted);
        Assertions.assertTrue(formatted.contains("\n    \"\"\"\n  }"), formatted);
        // The short insert of the sink is not changed
        Assertions.assertTrue(formatted.contains("query = \"insert into t(a) values(?)\""), formatted);
        // The same SQL apart from the whitespace
        Config parsed = ConfigFactory.parseString(formatted);
        String sql = parsed.getConfig("transform.Sql").getString("query");
        Assertions.assertEquals(QUERY.replaceAll("\\s+", " ").toLowerCase(),
                sql.trim().replaceAll("\\s+", " ").toLowerCase());
        // Escaped quotes of the HOCON string become plain quotes
        String quoted = config.replace("channel = 'web'", "channel = \\\"web\\\"");
        Assertions.assertTrue(SqlFormatter.formatQueries(quoted).contains("AND channel = \"web\"\n"),
                SqlFormatter.formatQueries(quoted));
        // Nothing to format
        String unchanged = config.replace(QUERY, "select a from t");
        Assertions.assertSame(unchanged, SqlFormatter.formatQueries(unchanged));
    }
}
