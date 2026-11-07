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

-- The "stop all with savepoint" of the SeaTunnel monitor records the stopped jobs here, the "restore" reads the last one.
-- Run it once by hand, it can be run again.

-- ----------------------------
-- Table structure for t_ds_seatunnel_savepoint_batch
-- ----------------------------
CREATE TABLE IF NOT EXISTS `t_ds_seatunnel_savepoint_batch`
(
    `id` int NOT NULL AUTO_INCREMENT COMMENT 'id',
    `operator_id` int DEFAULT NULL COMMENT 'user id of the stop',
    `operator_name` varchar(64) DEFAULT NULL COMMENT 'user name of the stop',
    `create_time` datetime DEFAULT NULL COMMENT 'time of the stop',
    `jobs` text DEFAULT NULL COMMENT 'JSON: the jobs stopped with a savepoint',
    `task_instance_ids` text DEFAULT NULL COMMENT 'JSON: the SeaTunnel task instances that ran then',
    PRIMARY KEY (`id`)
) ENGINE = InnoDB
  AUTO_INCREMENT = 1
  DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_bin COMMENT = 'the stops of all the jobs of the SeaTunnel cluster with a savepoint';
