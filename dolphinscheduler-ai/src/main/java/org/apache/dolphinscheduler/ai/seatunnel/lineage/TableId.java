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

import java.util.Objects;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * The identifier of a table or a topic flowing through a job, as SeaTunnel names it: database, schema (PostgreSQL)
 * and table. A Kafka topic is a table without database.
 *
 * @param database may be null
 * @param schema   may be null
 */
public record TableId(String database, String schema, String table) {

    public TableId {
        database = blankToNull(database);
        schema = blankToNull(schema);
        table = Objects.requireNonNullElse(table, "");
    }

    /**
     * @param path {@code table}, {@code database.table} or, with a schema, {@code database.schema.table}
     */
    public static TableId parse(String path, boolean withSchema, String defaultDatabase) {
        String[] parts = path.trim().split("\\.");
        if (withSchema && parts.length >= 3) {
            return new TableId(parts[0], parts[1], join(parts, 2));
        }
        if (withSchema && parts.length == 2) {
            return new TableId(defaultDatabase, parts[0], parts[1]);
        }
        if (parts.length >= 2) {
            return new TableId(parts[0], null, join(parts, 1));
        }
        return new TableId(defaultDatabase, null, parts[0]);
    }

    /**
     * @return the name shown in the database column: schema.table or table
     */
    public String object() {
        return schema == null ? table : schema + "." + table;
    }

    /**
     * @return database.schema.table without the missing parts
     */
    public String path() {
        return Stream.of(database, schema, table).filter(Objects::nonNull).collect(Collectors.joining("."));
    }

    private static String join(String[] parts, int from) {
        return String.join(".", java.util.Arrays.copyOfRange(parts, from, parts.length));
    }

    private static String blankToNull(String value) {
        return value == null || value.isBlank() ? null : value;
    }
}
