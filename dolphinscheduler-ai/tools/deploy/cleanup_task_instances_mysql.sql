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
-- 历史任务实例清理（MySQL，DolphinScheduler 3.4.2），手动执行。
--
-- 删除 60 天前、已结束的工作流里已结束的任务实例：
--   t_ds_task_instance、t_ds_task_instance_context，以及 t_ds_task_group_queue 中对应的排队记录。
-- 不删除：工作流定义、工作流实例、子工作流关系、告警、审计日志、命令表、日志文件；
--         运行中、暂停（可恢复）、等待中的工作流和它们的任务。
-- 删除后：60 天前的工作流实例仍在列表中（状态、耗时都在），但实例详情的 DAG 上看不到各任务的运行状态，
--         也不能再“从失败节点恢复”。
--
-- 执行方法：
--   1. 先备份 t_ds_task_instance、t_ds_task_instance_context，在业务低峰期执行；
--   2. 按顺序逐段执行；第 2 步每执行一轮看一次影响的行数，INSERT 影响 0 行时说明已经删完；
--   3. 可以随时中断，之后从第 1 步重新开始即可（暂存表中的 id 会被接着删除）。
-- 保留天数：修改第 1 步的 INTERVAL 60 DAY。每批条数：修改第 2 步的 LIMIT 10000。
--
-- 状态码：工作流实例 5 停止、6 失败、7 成功为已结束（3 暂停可恢复，不删）；
--         任务实例 6 失败、7 成功、9 kill、13 强制成功为已结束（3 暂停恢复时需要，不删）。

-- ----------------------------
-- 第 0 步：预估（只读）
-- ----------------------------
SELECT COUNT(*) AS task_instances_to_delete
FROM t_ds_workflow_instance w
JOIN t_ds_task_instance t ON t.workflow_instance_id = w.id
WHERE w.start_time < NOW() - INTERVAL 60 DAY
  AND w.end_time < NOW() - INTERVAL 60 DAY
  AND w.state IN (5, 6, 7)
  AND t.state IN (6, 7, 9, 13);

SELECT TABLE_NAME, TABLE_ROWS, ROUND((DATA_LENGTH + INDEX_LENGTH) / 1024 / 1024) AS size_mb
FROM information_schema.TABLES
WHERE TABLE_SCHEMA = DATABASE()
  AND TABLE_NAME IN ('t_ds_task_instance', 't_ds_task_instance_context', 't_ds_task_group_queue');

-- ----------------------------
-- 第 1 步：截止时间（本次执行的所有批次使用同一个时间）和暂存表
-- ----------------------------
SET @cutoff = NOW() - INTERVAL 60 DAY;

CREATE TABLE IF NOT EXISTS tmp_ds_cleanup_ti (
  id int(11) NOT NULL,
  PRIMARY KEY (id)
) ENGINE = InnoDB;

-- ----------------------------
-- 第 2 步：分批删除。以下 5 条为一轮，重复执行，直到第一条 INSERT 影响 0 行
-- ----------------------------
INSERT IGNORE INTO tmp_ds_cleanup_ti
SELECT t.id
FROM t_ds_workflow_instance w
JOIN t_ds_task_instance t ON t.workflow_instance_id = w.id
WHERE w.start_time < @cutoff
  AND w.end_time < @cutoff
  AND w.state IN (5, 6, 7)
  AND t.state IN (6, 7, 9, 13)
ORDER BY t.id
LIMIT 10000;

DELETE c FROM t_ds_task_instance_context c JOIN tmp_ds_cleanup_ti x ON x.id = c.task_instance_id;

DELETE q FROM t_ds_task_group_queue q JOIN tmp_ds_cleanup_ti x ON x.id = q.task_id;

DELETE t FROM t_ds_task_instance t JOIN tmp_ds_cleanup_ti x ON x.id = t.id;

TRUNCATE TABLE tmp_ds_cleanup_ti;

-- ----------------------------
-- 第 3 步：收尾（全部删完后执行一次）
-- ----------------------------
DROP TABLE IF EXISTS tmp_ds_cleanup_ti;

-- 更新统计信息，查询计划按新的数据量选择索引
ANALYZE TABLE t_ds_task_instance, t_ds_task_instance_context, t_ds_task_group_queue;

-- 回收磁盘空间（可选）：OPTIMIZE 会重建表，期间锁表，只在停机窗口执行；不执行也不影响查询速度。
-- OPTIMIZE TABLE t_ds_task_instance, t_ds_task_instance_context;

-- ----------------------------
-- 可选：索引。首页的任务实例统计和任务实例页面按 project_code + start_time 查询，
-- 原表没有这个索引。MySQL 5.7 / 8.0 在线添加，不锁表。只需执行一次。
-- 执行前先确认没有同名索引：SHOW INDEX FROM t_ds_task_instance;
-- ----------------------------
-- ALTER TABLE t_ds_task_instance ADD INDEX idx_project_start (project_code, start_time), ALGORITHM = INPLACE, LOCK = NONE;
