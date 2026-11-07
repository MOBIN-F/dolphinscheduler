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
    cpu_usage: 'CPU Usage',
    memory_usage: 'Memory Usage',
    disk_usage: 'Disk Usage',
    create_time: 'Create Time',
    last_heartbeat_time: 'Last Heartbeat Time',
    directory_detail: 'Directory Detail',
    host: 'Host',
    directory: 'Directory',
    running_workflows: 'Running Workflows',
    workflow_name: 'Workflow Instance',
    workflow_state: 'State',
    workflow_start_time: 'Start Time',
    workflow_run_times: 'Run Times',
    running_tasks: 'Running Tasks',
    master_no_data_result_title: 'No Master Nodes Exist',
    master_no_data_result_desc:
      'Currently, there are no master nodes exist, please create a master node and refresh this page'
  },
  worker: {
    cpu_usage: 'CPU Usage',
    memory_usage: 'Memory Usage',
    disk_usage: 'Disk Usage',
    thread_pool_usage: 'Thread Pool Usage',
    create_time: 'Create Time',
    last_heartbeat_time: 'Last Heartbeat Time',
    directory_detail: 'Directory Detail',
    host: 'Host',
    directory: 'Directory',
    running_tasks: 'Running Tasks',
    task_name: 'Task Name',
    task_type: 'Task Type',
    task_workflow_instance: 'Workflow Instance',
    task_start_time: 'Start Time',
    worker_no_data_result_title: 'No Worker Nodes Exist',
    worker_no_data_result_desc:
      'Currently, there are no worker nodes exist, please create a worker node and refresh this page'
  },
  kafka_lag: {
    only_running: 'Running only',
    search: 'Search task / topic / consumer group',
    refresh: 'Refresh',
    sampled_at: 'Sampled at',
    tasks: 'Kafka source tasks',
    running_tasks: 'Running',
    total_lag: 'Total lag',
    growing: 'Lag growing',
    hint: 'Lag = the latest offset of each partition minus the offset committed by the consumer group. SeaTunnel commits the offsets at the checkpoints, the lag goes up and down with the checkpoint interval; the change and the rate compare with the previous sample (about 30s ago)',
    task_name: 'Task',
    project: 'Project',
    state: 'State',
    never_run: 'Never run',
    consumer_group: 'Consumer group',
    topics: 'Topics',
    connection: 'Kafka connection',
    lag: 'Total lag',
    lag_change: 'Lag change',
    consume_rate: 'Consume rate',
    per_second: 'msg/s',
    committed_partitions: 'Committed / partitions',
    not_committed: 'Not committed',
    unknown: 'Unknown',
    error: 'Failed',
    partition: 'Partition',
    end_offset: 'Latest offset',
    committed_offset: 'Committed offset',
    no_data: 'No SeaTunnel task reads Kafka',
    no_running:
      'No running task reads Kafka, turn off "Running only" to see all of them'
  },
  seatunnel: {
    active_master: 'Active Master',
    no_active_master: 'Not found',
    answered_by: 'Answered by',
    queried_at: 'Refreshed at',
    refresh: 'Refresh',
    rest_addresses: 'REST addresses',
    overview: 'Overview',
    version: 'Version',
    slots: 'Slots (free / total)',
    workers: 'Workers',
    running_jobs_count: 'Running',
    pending_jobs: 'Pending',
    finished_jobs: 'Finished',
    failed_jobs: 'Failed',
    cancelled_jobs: 'Cancelled',
    nodes: 'Nodes',
    role_master: 'Master',
    role_worker: 'Worker',
    role_unknown: 'Node',
    standby_master: 'Standby Master',
    offline: 'Offline',
    offline_desc: 'In hazelcast-client.yaml, not in the cluster',
    roles_from_config:
      'The roles are told by the ports of hazelcast-master.yaml / hazelcast-worker.yaml of SeaTunnel on the api server',
    system_cpu: 'Machine CPU',
    heap_usage: 'Heap',
    process_cpu: 'Process CPU',
    threads: 'Threads',
    processors: 'Processors',
    heap: 'Heap (used / max)',
    physical_memory: 'Physical memory (free / total)',
    running_jobs: 'Running jobs',
    job_name: 'Job name',
    job_id: 'Job ID',
    job_status: 'Status',
    create_time: 'Submitted',
    start_time: 'Started',
    read_count: 'Read',
    write_count: 'Written',
    committed_count: 'Committed',
    restored:
      'The job was restored or restarted at {start} (submitted at {create}), e.g. after a master switch',
    no_running_jobs: 'No running job',
    operation: 'Operation',
    savepoint_stop: 'Stop with Savepoint',
    savepoint_stop_confirm:
      'Stop the job {name} with a savepoint? Check "Restore from savepoint" when you run or rerun the DolphinScheduler task to restore it',
    savepoint_triggered:
      'The savepoint has been triggered, the job stops once the savepoint is done',
    savepoint_stop_all: 'Stop All with Savepoint',
    savepoint_stop_all_confirm:
      'Every running job of the cluster will be stopped with a savepoint (e.g. before maintaining the cluster). Check "Restore from savepoint" when you run or rerun the DolphinScheduler tasks to restore them. Continue?',
    savepoint_stop_all_result: 'Stop with Savepoint',
    savepoint_stop_all_none: 'There is no running job in the cluster',
    savepoint_stop_all_success:
      'A savepoint has been triggered for all the {count} jobs',
    savepoint_stop_all_partial:
      'A savepoint has been triggered for {success} jobs, {failed} jobs failed:',
    close: 'Close',
    savepoint_stop_all_phrase: 'stop all with savepoint',
    savepoint_stop_all_input_tip: 'Type {phrase} to confirm',
    confirm: 'Confirm',
    cancel: 'Cancel',
    restore: 'Restore All',
    restore_phrase: 'restore all from savepoint',
    restore_batch: 'Last stop all with savepoint: {time}, by {operator}',
    restore_tips:
      'The checked workflow instances are recovered: only the stopped tasks run again, the SeaTunnel tasks restore their savepoints',
    restore_no_batch: 'There is no stop all with savepoint',
    restore_workflow_instance: 'Workflow Instance',
    restore_project: 'Project',
    restore_tasks: 'SeaTunnel Tasks',
    restore_savepoint_time: 'Savepoint Time',
    restore_status: 'Status',
    restore_status_RESTORABLE: 'Restorable',
    restore_status_SAVEPOINT_PENDING: 'Savepoint not done',
    restore_status_NOT_DS_JOB: 'Not a DS job, restore by hand',
    restore_status_USED: 'Restored',
    restore_status_RUNNING: 'Task running',
    restore_status_NOT_STOPPED: 'Instance not stopped',
    restore_input_tip:
      '{count} workflow instances checked, type {phrase} to confirm',
    restore_result: 'Restore All',
    restore_success: 'All the {count} workflow instances are restored',
    restore_partial:
      '{success} workflow instances are restored, {failed} failed:',
    not_configured_title: 'The SeaTunnel cluster is not configured',
    not_configured_desc:
      'Set ai.seatunnel.home (SeaTunnel on the api server) or ai.seatunnel.rest-urls (e.g. http://node01:8080,http://node02:8080) in application.yaml of the api server, then restart it',
    unreachable_title: 'The SeaTunnel cluster can not be reached'
  },
  alert_server: {
    alert_server_no_data_result_title: 'No Alert Server Nodes Exist',
    alert_server_no_data_result_desc:
      'Currently, there are no alert server nodes exist, please create a alert server node and refresh this page'
  },
  db: {
    health_state: 'Health State',
    max_connections: 'Max Connections',
    threads_connections: 'Threads Connections',
    threads_running_connections: 'Threads Running Connections',
    db_no_data_result_title: 'No DB Nodes Exist',
    db_no_data_result_desc:
      'Currently, there are no DB nodes exist, please create a DB node and refresh this page'
  },
  statistics: {
    command_statistics_list: 'Command Statistics List',
    failure_command_statistics_list: 'Failure Command Statistics List',
    command_type: 'Command Type',
    command_param: 'Command Param',
    task_info: 'Task Info',
    task_params: 'Task Params',
    worker_info: 'Worker Info',
    warning_info: 'Warning Info',
    executor_id: 'Executor Id',
    message: 'Message',
    time: 'Time'
  },
  audit_log: {
    user_name: 'User Name',
    operation_type: 'Operation Type',
    model_type: 'Model Type',
    model_name: 'Model Name',
    latency: 'Latency',
    description: 'Description',
    create_time: 'Create Time',
    start_time: 'Start Time',
    end_time: 'End Time',
    user_audit: 'User Audit',
    project_audit: 'Project Audit',
    create: 'Create',
    update: 'Update',
    delete: 'Delete',
    read: 'Read'
  }
}
