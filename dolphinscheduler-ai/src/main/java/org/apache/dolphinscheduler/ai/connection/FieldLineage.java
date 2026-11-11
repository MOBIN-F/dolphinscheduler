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

import java.util.List;

/**
 * The fields of a SeaTunnel config from the sources to the sinks: for each sink, its columns with the source field
 * writing them, the transforms on the way and whether the types fit; the columns no field writes and the source fields
 * no sink gets. Derived from the config and the descriptions of the selected objects only, see
 * {@link SinkTableChecker#lineage}.
 *
 * @param notes what can not be derived, e.g. a transform which is not understood
 */
public record FieldLineage(List<SinkLineage>sinks,List<String>notes){

public enum Status {

    /** written as it is, the types fit */
    OK,
    /** renamed or converted on the way, the types fit */
    CONVERTED,
    /** the type does not fit the column */
    TYPE_MISMATCH,
    /** a column which is not null and has no default, no field writes it */
    MISSING_REQUIRED,
    /** a column which may be left out, no field writes it */
    MISSING_OPTIONAL,
    /** a column with a default value or generated, no field writes it: usually not written */
    DEFAULTED,
    /** a field which is not a column of the table */
    NOT_A_COLUMN,
    /** a field written by its position to a column of another name, e.g. the ? of a custom query */
    NAME_MISMATCH,
    /** the type of the field is not known */
    UNKNOWN
    }

    /**
     * @param table          the table, topic or path written, null when not known
     * @param connection     the registered connection the sink references, {@code ${stconn.<key>...}}
     * @param object         the table to read the structure of, {@code database.table} or {@code schema.table}
     * @param existingTable  the target is an existing table with a known structure: its columns are listed
     * @param binding        how the fields are written: {@code columns} by their names, {@code positional} to the
     *                       {@code ?} of a custom query by their position, {@code named} to its {@code :name}
     * @param columns        the columns of the table, then the fields which are not columns; the fields reaching the
     *                       sink without a known table
     * @param unwritten      the source fields no column gets
     * @param known          false when the fields reaching the sink can not be derived, see the notes
     */
    public record SinkLineage(String plugin, String location, String table, String connection, String object,
                              boolean existingTable, String binding, List<ColumnMapping> columns,
                              List<SourceField> unwritten, boolean known) {
    }

    /**
     * @param column     the column, or the name of the field without a known table
     * @param columnType the database type of the column, null without a known table
     * @param schemaType the SeaTunnel type of the column
     * @param required   not null without a default value
     * @param source     the source field, null when no field writes the column or when it is computed
     * @param steps      the transforms from the source to the sink
     * @param fieldType  the type reaching the sink, null when not known
     * @param message    e.g. the conversion to use for a type which does not fit
     */
    public record ColumnMapping(String column, String columnType, String schemaType, boolean primaryKey,
                                boolean required, SourceField source, List<Step> steps, String fieldType, Status status,
                                String message) {
    }

    /**
     * @param path a field of a source, nested fields joined with dots, e.g. {@code Payload.Deal}
     * @param type its type in the source
     */
    public record SourceField(String plugin, String path, String type) {
    }

    /**
     * A transform on the way of a field.
     *
     * @param plugin     e.g. Sql, FieldMapper
     * @param kind       rename, convert, expression, copy or metadata
     * @param expression e.g. the expression of the Sql transform, the old name of a rename
     * @param type       the type after the step, null when not known
     */
    public record Step(String plugin, String kind, String expression, String type) {
    }
}
