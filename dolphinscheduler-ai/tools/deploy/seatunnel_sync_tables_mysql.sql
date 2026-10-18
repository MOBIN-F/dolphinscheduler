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

-- ----------------------------
-- Table structure for t_ds_seatunnel_sync_task
-- ----------------------------
CREATE TABLE IF NOT EXISTS `t_ds_seatunnel_sync_task`
(
    `id` int NOT NULL AUTO_INCREMENT COMMENT 'id',
    `task_code` bigint NOT NULL COMMENT 'task definition code',
    `project_code` bigint NOT NULL COMMENT 'project code',
    `workflow_code` bigint DEFAULT NULL COMMENT 'workflow definition code',
    `task_version` int DEFAULT NULL COMMENT 'task version parsed by the refresh',
    `refresh_status` varchar(16) DEFAULT NULL COMMENT 'OK, PARTIAL or FAILED',
    `message` text DEFAULT NULL COMMENT 'why an object could not be expanded',
    `refresh_user` int DEFAULT NULL COMMENT 'user id of the refresh',
    `refresh_time` datetime DEFAULT NULL COMMENT 'refresh time',
    PRIMARY KEY (`id`),
    UNIQUE KEY `uniq_seatunnel_sync_task` (`task_code`)
) ENGINE = InnoDB
  AUTO_INCREMENT = 1
  DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_bin COMMENT = 'refresh state of the SeaTunnel tasks';

-- ----------------------------
-- Table structure for t_ds_seatunnel_sync_relation
-- ----------------------------
CREATE TABLE IF NOT EXISTS `t_ds_seatunnel_sync_relation`
(
    `id` bigint NOT NULL AUTO_INCREMENT COMMENT 'id',
    `task_code` bigint NOT NULL COMMENT 'task definition code',
    `project_code` bigint NOT NULL COMMENT 'project code',
    `workflow_code` bigint DEFAULT NULL COMMENT 'workflow definition code',
    `source_category` varchar(64) DEFAULT NULL COMMENT 'source KAFKA, MYSQL, POSTGRESQL, CLICKHOUSE, HTTP, S3, OTHER...',
    `source_plugin` varchar(64) DEFAULT NULL COMMENT 'source SeaTunnel plugin name',
    `source_conn_key` varchar(64) DEFAULT NULL COMMENT 'source registered connection key',
    `source_address` varchar(1024) DEFAULT NULL COMMENT 'source normalized host:port list',
    `source_database_name` varchar(255) DEFAULT NULL COMMENT 'source database',
    `source_object_name` varchar(1024) DEFAULT NULL COMMENT 'source table, topic or path',
    `source_rule` varchar(1024) DEFAULT NULL COMMENT 'source config text of the object',
    `source_mode` varchar(16) DEFAULT NULL COMMENT 'source LITERAL, REGEX, SQL, PARAM or UNKNOWN',
    `sink_category` varchar(64) DEFAULT NULL COMMENT 'sink KAFKA, MYSQL, POSTGRESQL, CLICKHOUSE, HTTP, S3, OTHER...',
    `sink_plugin` varchar(64) DEFAULT NULL COMMENT 'sink SeaTunnel plugin name',
    `sink_conn_key` varchar(64) DEFAULT NULL COMMENT 'sink registered connection key',
    `sink_address` varchar(1024) DEFAULT NULL COMMENT 'sink normalized host:port list',
    `sink_database_name` varchar(255) DEFAULT NULL COMMENT 'sink database',
    `sink_object_name` varchar(1024) DEFAULT NULL COMMENT 'sink table, topic or path',
    `sink_rule` varchar(1024) DEFAULT NULL COMMENT 'sink config text of the object',
    `sink_mode` varchar(16) DEFAULT NULL COMMENT 'sink LITERAL, REGEX, SQL, PARAM or UNKNOWN',
    `stale` tinyint DEFAULT NULL COMMENT '0 refreshed, 1 kept from an earlier refresh, 2 regular expression not expanded',
    `create_time` datetime DEFAULT NULL COMMENT 'refresh time',
    PRIMARY KEY (`id`),
    KEY `idx_seatunnel_sync_relation_task` (`task_code`),
    KEY `idx_seatunnel_sync_relation_source` (`source_category`, `source_address`(191)),
    KEY `idx_seatunnel_sync_relation_sink` (`sink_category`, `sink_address`(191)),
    KEY `idx_seatunnel_sync_relation_source_object` (`source_object_name`(191)),
    KEY `idx_seatunnel_sync_relation_sink_object` (`sink_object_name`(191))
) ENGINE = InnoDB
  AUTO_INCREMENT = 1
  DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_bin COMMENT = 'source -> sink objects of the SeaTunnel tasks';
