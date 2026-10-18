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

/**
 * An object a source plugin declares to read: a table or topic written in the config, a regular expression, a table
 * of a SQL query, or a name with a task parameter.
 *
 * @param rule          the config text, e.g. {@code table_path = "shop.order_.*"}
 * @param table         the table, null for a regular expression
 * @param pathRegex     for {@link LineageMode#REGEX}: matched against the full path (database.table,
 *                      database.schema.table or the topic)
 * @param databaseRegex for {@link LineageMode#REGEX}: the databases to list, null when the database is not known
 * @param routable      whether SeaTunnel names the rows of the object with this table, so that the sink
 *                      placeholders such as {@code ${table_name}} can be replaced
 */
public record DeclaredObject(LineageMode mode, String rule, TableId table, String pathRegex, String databaseRegex,
                             boolean routable) {

    public static DeclaredObject literal(String rule, TableId table) {
        return new DeclaredObject(LineageMode.LITERAL, rule, table, null, null, true);
    }

    public static DeclaredObject regex(String rule, String pathRegex, String databaseRegex) {
        return new DeclaredObject(LineageMode.REGEX, rule, null, pathRegex, databaseRegex, true);
    }

    public static DeclaredObject sql(String rule, TableId table, boolean routable) {
        return new DeclaredObject(LineageMode.SQL, rule, table, null, null, routable);
    }

    public static DeclaredObject param(String rule, TableId table) {
        return new DeclaredObject(LineageMode.PARAM, rule, table, null, null, false);
    }

    public static DeclaredObject unknown(String rule) {
        return new DeclaredObject(LineageMode.UNKNOWN, rule, null, null, null, false);
    }
}
