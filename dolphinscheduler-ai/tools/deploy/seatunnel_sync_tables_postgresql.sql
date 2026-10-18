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
-- The tables of the SeaTunnel sync lineage (源中心 -> 同步链路总览).
-- Safe to run again: the tables and indexes are only created when they do not exist.

--
-- Table structure for t_ds_seatunnel_sync_task
--
CREATE TABLE IF NOT EXISTS t_ds_seatunnel_sync_task
(
    id serial NOT NULL,
    task_code bigint NOT NULL,
    project_code bigint NOT NULL,
    workflow_code bigint DEFAULT NULL,
    task_version int DEFAULT NULL,
    refresh_status varchar(16) DEFAULT NULL,
    message text DEFAULT NULL,
    refresh_user int DEFAULT NULL,
    refresh_time timestamp DEFAULT NULL,
    PRIMARY KEY (id),
    CONSTRAINT uniq_seatunnel_sync_task UNIQUE (task_code)
);

--
-- Table structure for t_ds_seatunnel_sync_relation
--
CREATE TABLE IF NOT EXISTS t_ds_seatunnel_sync_relation
(
    id bigserial NOT NULL,
    task_code bigint NOT NULL,
    project_code bigint NOT NULL,
    workflow_code bigint DEFAULT NULL,
    source_category varchar(64) DEFAULT NULL,
    source_plugin varchar(64) DEFAULT NULL,
    source_conn_key varchar(64) DEFAULT NULL,
    source_address varchar(1024) DEFAULT NULL,
    source_database_name varchar(255) DEFAULT NULL,
    source_object_name varchar(1024) DEFAULT NULL,
    source_rule varchar(1024) DEFAULT NULL,
    source_mode varchar(16) DEFAULT NULL,
    sink_category varchar(64) DEFAULT NULL,
    sink_plugin varchar(64) DEFAULT NULL,
    sink_conn_key varchar(64) DEFAULT NULL,
    sink_address varchar(1024) DEFAULT NULL,
    sink_database_name varchar(255) DEFAULT NULL,
    sink_object_name varchar(1024) DEFAULT NULL,
    sink_rule varchar(1024) DEFAULT NULL,
    sink_mode varchar(16) DEFAULT NULL,
    stale smallint DEFAULT NULL,
    create_time timestamp DEFAULT NULL,
    PRIMARY KEY (id)
);
CREATE INDEX IF NOT EXISTS idx_seatunnel_sync_relation_task ON t_ds_seatunnel_sync_relation (task_code);
CREATE INDEX IF NOT EXISTS idx_seatunnel_sync_relation_source ON t_ds_seatunnel_sync_relation (source_category, source_address);
CREATE INDEX IF NOT EXISTS idx_seatunnel_sync_relation_sink ON t_ds_seatunnel_sync_relation (sink_category, sink_address);
CREATE INDEX IF NOT EXISTS idx_seatunnel_sync_relation_source_object ON t_ds_seatunnel_sync_relation (source_object_name);
CREATE INDEX IF NOT EXISTS idx_seatunnel_sync_relation_sink_object ON t_ds_seatunnel_sync_relation (sink_object_name);
