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

export default {
  master: {
    cpu_usage: '处理器使用量',
    memory_usage: '内存使用量',
    disk_usage: '磁盘使用量',
    create_time: '创建时间',
    last_heartbeat_time: '最后心跳时间',
    directory_detail: '目录详情',
    host: '主机',
    directory: '注册目录',
    running_workflows: '运行中的工作流',
    workflow_name: '工作流实例',
    workflow_state: '状态',
    workflow_start_time: '开始时间',
    workflow_run_times: '运行次数',
    running_tasks: '运行中的任务',
    master_no_data_result_title: 'Master节点不存在',
    master_no_data_result_desc:
      '目前没有任何Master节点，请先创建Master节点，再访问该页面'
  },
  worker: {
    cpu_usage: '处理器使用量',
    memory_usage: '内存使用量',
    disk_usage: '磁盘使用量',
    thread_pool_usage: '线程池使用量',
    create_time: '创建时间',
    last_heartbeat_time: '最后心跳时间',
    directory_detail: '目录详情',
    host: '主机',
    directory: '注册目录',
    running_tasks: '运行中的任务',
    task_name: '任务名称',
    task_type: '任务类型',
    task_workflow_instance: '工作流实例',
    task_start_time: '开始时间',
    worker_no_data_result_title: 'Worker节点不存在',
    worker_no_data_result_desc:
      '目前没有任何Worker节点，请先创建Worker节点，再访问该页面'
  },
  kafka_lag: {
    only_running: '只看运行中',
    search: '搜索任务名 / topic / 消费者组',
    refresh: '刷新',
    sampled_at: '采样于',
    tasks: 'Kafka 来源任务',
    running_tasks: '运行中',
    total_lag: '总 lag',
    growing: 'lag 增长中',
    hint: 'lag = 各分区最新 offset − 消费者组已提交的 offset。SeaTunnel 在 checkpoint 时提交位点，lag 会随 checkpoint 间隔波动；lag 变化和消费速率与上一次采样（约 30s 前）比较',
    task_name: '任务名称',
    project: '项目',
    state: '运行状态',
    never_run: '未运行',
    consumer_group: '消费者组',
    topics: 'Topic',
    connection: 'Kafka 连接',
    lag: '总 lag',
    lag_change: 'lag 变化',
    consume_rate: '消费速率',
    per_second: '条/s',
    committed_partitions: '已提交 / 分区',
    not_committed: '未提交',
    unknown: '无法确定',
    error: '读取失败',
    partition: '分区',
    end_offset: '最新 offset',
    committed_offset: '已提交 offset',
    no_data: '没有 Kafka 来源的 SeaTunnel 任务',
    no_running: '没有运行中的 Kafka 来源任务，关闭“只看运行中”查看全部'
  },
  seatunnel: {
    active_master: 'Active Master',
    no_active_master: '未找到',
    answered_by: '应答节点',
    queried_at: '刷新于',
    refresh: '刷新',
    rest_addresses: 'REST 地址',
    overview: '集群概况',
    version: '版本',
    slots: 'Slot（空闲 / 总数）',
    workers: 'Worker 数',
    running_jobs_count: '运行中',
    pending_jobs: '排队中',
    finished_jobs: '已完成',
    failed_jobs: '失败',
    cancelled_jobs: '已取消',
    nodes: '节点',
    role_master: 'Master',
    role_worker: 'Worker',
    role_unknown: '节点',
    standby_master: 'Standby Master',
    offline: '离线',
    offline_desc: '已在 hazelcast-client.yaml 中配置，但不在集群中',
    roles_from_config:
      '角色按 api 服务器上 SeaTunnel 的 hazelcast-master.yaml / hazelcast-worker.yaml 端口推断',
    system_cpu: '机器 CPU',
    heap_usage: '堆内存',
    process_cpu: '进程 CPU',
    threads: '线程数',
    processors: '处理器',
    heap: '堆（已用 / 最大）',
    physical_memory: '物理内存（空闲 / 总数）',
    running_jobs: '运行中的作业',
    job_name: '作业名称',
    job_id: 'Job ID',
    job_status: '状态',
    create_time: '提交时间',
    start_time: '开始时间',
    read_count: '读取条数',
    write_count: '写入条数',
    committed_count: '提交条数',
    restored:
      '作业在 {start} 被恢复或重启过（提交于 {create}），例如发生了 master 切换',
    no_running_jobs: '没有运行中的作业',
    operation: '操作',
    savepoint_stop: 'Savepoint 停止',
    savepoint_stop_confirm:
      '停止作业 {name} 并保存 savepoint？对应的 DolphinScheduler 任务运行或重跑时勾选“从 savepoint 恢复”即可恢复',
    savepoint_triggered: '已触发 savepoint，作业完成 savepoint 后将停止',
    savepoint_stop_all: '全部 Savepoint 停止',
    savepoint_stop_all_confirm:
      '将对集群中所有运行中的作业做 savepoint 并停止（例如在维护集群之前）。对应的 DolphinScheduler 任务运行或重跑时勾选“从 savepoint 恢复”即可恢复。确定继续？',
    savepoint_stop_all_result: 'Savepoint 停止结果',
    savepoint_stop_all_none: '集群中没有运行中的作业',
    savepoint_stop_all_success: '已对全部 {count} 个作业触发 savepoint',
    savepoint_stop_all_partial:
      '{success} 个作业已触发 savepoint，{failed} 个作业失败：',
    close: '关闭',
    savepoint_stop_all_phrase: '全部savepoint停止',
    savepoint_stop_all_input_tip: '请输入 {phrase} 以确认',
    confirm: '确认',
    cancel: '取消',
    restore: '一键恢复',
    restore_phrase: '全部savepoint恢复',
    restore_batch: '上次全部 Savepoint 停止：{time}，操作人 {operator}',
    restore_tips:
      '对勾选的工作流实例执行“恢复运行”：只重新运行被停止的任务，SeaTunnel 任务从各自的 savepoint 恢复',
    restore_no_batch: '没有全部 Savepoint 停止的记录',
    restore_workflow_instance: '工作流实例',
    restore_project: '项目',
    restore_tasks: 'SeaTunnel 任务',
    restore_savepoint_time: 'Savepoint 时间',
    restore_status: '状态',
    restore_status_RESTORABLE: '可恢复',
    restore_status_SAVEPOINT_PENDING: 'savepoint 未完成',
    restore_status_NOT_DS_JOB: '非 DS 作业，需手动恢复',
    restore_status_USED: '已恢复',
    restore_status_RUNNING: '任务运行中',
    restore_status_NOT_STOPPED: '实例未停止',
    restore_input_tip: '已勾选 {count} 个工作流实例，请输入 {phrase} 以确认',
    restore_result: '一键恢复结果',
    restore_success: '已恢复全部 {count} 个工作流实例',
    restore_partial: '{success} 个工作流实例已恢复，{failed} 个失败：',
    not_configured_title: '未配置 SeaTunnel 集群',
    not_configured_desc:
      '在 api-server 的 application.yaml 中设置 ai.seatunnel.home（api 服务器上的 SeaTunnel 安装目录）或 ai.seatunnel.rest-urls（例如 http://node01:8080,http://node02:8080），然后重启 api-server',
    unreachable_title: '无法访问 SeaTunnel 集群'
  },
  alert_server: {
    alert_server_no_data_result_title: 'Alert Server节点不存在',
    alert_server_no_data_result_desc:
      '目前没有任何Alert Server节点，请先创建Alert Server节点，再访问该页面'
  },
  db: {
    health_state: '健康状态',
    max_connections: '最大连接数',
    threads_connections: '当前连接数',
    threads_running_connections: '数据库当前活跃连接数',
    db_no_data_result_title: 'DB节点不存在',
    db_no_data_result_desc: '目前没有任何DB节点，请先创建DB节点，再访问该页面'
  },
  statistics: {
    command_statistics_list: '命令统计列表',
    failure_command_statistics_list: '失败命令统计列表',
    command_type: '命令类型',
    command_param: '命令参数',
    task_info: '任务信息',
    task_params: '任务参数',
    worker_info: 'Worker信息',
    warning_info: '警告信息',
    executor_id: '执行用户Id',
    message: '错误信息',
    time: '时间'
  },
  audit_log: {
    user_name: '用户名称',
    operation_type: '操作类型',
    model_type: '模型类型',
    model_name: '模型名称',
    latency: '耗时',
    description: '描述',
    create_time: '创建时间',
    start_time: '开始时间',
    end_time: '结束时间',
    user_audit: '用户管理审计',
    project_audit: '项目管理审计',
    create: '创建',
    update: '更新',
    delete: '删除',
    read: '读取'
  }
}
