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

interface DatabaseRes {
  dbType: string
  state: string
  maxConnections: number
  maxUsedConnections: number
  threadsConnections: number
  threadsRunningConnections: number
  date: string
}

type ServerNodeType = 'MASTER' | 'WORKER' | 'ALERT_SERVER'

interface ServerNode {
  id: number
  host: string
  port: number
  serverDirectory: string
  heartBeatInfo: string
  createTime: string
  lastHeartbeatTime: string
}

interface MasterNode extends ServerNode {
  serverStatus?: 'NORMAL' | 'BUZY'
}

interface WorkerNode extends ServerNode {
  serverStatus?: 'NORMAL' | 'BUZY'
  workerHostWeight?: number
  threadPoolUsage?: number
}

interface AlertNode extends MasterNode {}

interface WorkflowExecutor {
  id: number
  name: string
  projectCode: number
  workflowDefinitionCode: number
  state: string
  startTime: string
  runTimes: number
}

interface TaskExecutor {
  id: number
  name: string
  taskType: string
  projectCode: number
  workflowInstanceId: number
  workflowInstanceName: string
  startTime: number
}

interface SeatunnelOverview {
  version?: string
  totalSlot?: number
  unassignedSlot?: number
  workers?: number
  runningJobs?: number
  pendingJobs?: number
  finishedJobs?: number
  failedJobs?: number
  cancelledJobs?: number
}

interface SeatunnelEndpoint {
  url: string
  reachable: boolean
  error?: string
}

interface SeatunnelNode {
  host: string
  port: number
  role: 'MASTER' | 'WORKER' | 'UNKNOWN'
  active: boolean
  online: boolean
  processors?: number
  processCpuLoad?: number
  systemCpuLoad?: number
  heapUsage?: number
  heapUsed?: string
  heapMax?: string
  physicalMemoryTotal?: string
  physicalMemoryFree?: string
  threads?: number
  metrics?: Record<string, string>
}

interface SeatunnelJob {
  jobId: string
  jobName: string
  jobStatus: string
  createTime?: string
  startTime?: string
  readCount?: number
  writeCount?: number
  committedCount?: number
  // the DolphinScheduler task instance of the job, found by the name of the job
  taskInstanceId?: number | null
  taskName?: string | null
  taskCode?: number | null
  // host:port of the DolphinScheduler worker, where the client of the job runs
  workerHost?: string | null
  workflowInstanceId?: number | null
  workflowInstanceName?: string | null
  workflowDefinitionCode?: number | null
  projectCode?: number | null
  projectName?: string | null
  // the other running task instances of the job name, e.g. of a worker that died
  staleInstances?: number
  // the nodes of the cluster running the tasks of the job
  engineNodes?: SeatunnelEngineNode[]
  engineNodesComplete?: boolean
}

interface SeatunnelEngineNode {
  host: string
  port?: number | null
  role: 'MASTER' | 'WORKER' | 'UNKNOWN'
  taskGroups: number
}

interface SeatunnelSavepointResult {
  jobId: string
  jobName: string
  success: boolean
  message: string | null
}

type SeatunnelRestoreStatus =
  | 'RESTORABLE'
  | 'SAVEPOINT_PENDING'
  | 'NOT_DS_JOB'
  | 'USED'
  | 'RUNNING'
  | 'NOT_STOPPED'

interface SeatunnelRestoreItem {
  jobId: string
  jobName: string | null
  status: SeatunnelRestoreStatus
  message: string | null
  taskInstanceId: number | null
  taskName: string | null
  workflowInstanceId: number | null
  workflowInstanceName: string | null
  workflowInstanceState: string | null
  projectCode: number | null
  projectName: string | null
  savepointTime: string | null
  // host:port of the DolphinScheduler worker of the task instance
  workerHost?: string | null
  // the nodes of the cluster which ran the job when it was stopped, host:port
  engineNodes?: string[]
}

interface SeatunnelRestoreCandidates {
  batchId: number | null
  batchTime: string | null
  operatorName: string | null
  items: SeatunnelRestoreItem[]
}

interface SeatunnelRestoreResult {
  workflowInstanceId: number
  workflowInstanceName: string | null
  success: boolean
  message: string | null
}

interface SeatunnelCluster {
  configured: boolean
  message?: string
  answeredBy?: string
  activeMaster?: string
  rolesFromConfig: boolean
  queriedAt: number
  overview?: SeatunnelOverview
  endpoints: SeatunnelEndpoint[]
  nodes: SeatunnelNode[]
  runningJobs: SeatunnelJob[]
}

interface KafkaPartitionLag {
  topic: string
  partition: number
  endOffset: number
  committedOffset?: number
  lag?: number
}

interface KafkaLag {
  taskCode: number
  taskName: string
  projectCode: number
  projectName?: string
  workflowCode?: number
  lastRunState?: string
  lastRunStartTime?: string
  connKey?: string
  address?: string
  consumerGroup: string
  topics: string
  totalLag?: number
  lagChange?: number
  consumeRate?: number
  partitions: number
  committedPartitions: number
  partitionLags: KafkaPartitionLag[]
  status: 'OK' | 'NOT_COMMITTED' | 'UNKNOWN' | 'ERROR'
  message?: string
  sampledAt: number
}

export {
  DatabaseRes,
  MasterNode,
  WorkerNode,
  ServerNodeType,
  ServerNode,
  AlertNode,
  WorkflowExecutor,
  TaskExecutor,
  SeatunnelCluster,
  SeatunnelNode,
  SeatunnelJob,
  SeatunnelEngineNode,
  SeatunnelSavepointResult,
  SeatunnelRestoreStatus,
  SeatunnelRestoreItem,
  SeatunnelRestoreCandidates,
  SeatunnelRestoreResult,
  KafkaLag,
  KafkaPartitionLag
}
