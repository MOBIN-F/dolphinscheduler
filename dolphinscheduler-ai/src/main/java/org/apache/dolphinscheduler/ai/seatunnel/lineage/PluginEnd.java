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

import java.util.List;
import java.util.Map;

/**
 * A source or sink plugin of a job.
 *
 * @param section         source or sink
 * @param plugin          the plugin name, e.g. Kafka, Jdbc, MySQL-CDC
 * @param category        the kind of data source: KAFKA, MYSQL, POSTGRESQL, CLICKHOUSE, HTTP, S3, ORACLE..., or OTHER
 * @param address         the normalized addresses, e.g. {@code b1:9092,b2:9092} or {@code 10.0.0.5:3306}, may be empty
 * @param database        the database of the connection (JDBC url, CDC base-url), may be null
 * @param options         the scalar options of the plugin with the task parameters restored, used to connect to a
 *                        data source which is not registered (url, username, password, kafka.config.*)
 * @param inputs          plugin_input / source_table_name
 * @param outputs         plugin_output / result_table_name
 * @param objects         for a source: the objects it reads
 * @param target          for a sink: where it writes
 */
public record PluginEnd(String section, String plugin, String category, String address, String database,
                        Map<String, String> options, List<String> inputs, List<String> outputs,
                        List<DeclaredObject> objects, SinkTarget target) {

    public static final String OTHER = "OTHER";
}
