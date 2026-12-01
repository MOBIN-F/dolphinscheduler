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

import { axios } from '@/service/service'
import type { ServerNodeType } from './types'

export function queryDatabaseState(): any {
  return axios({
    url: '/monitor/databases',
    method: 'get'
  })
}

export function listMonitorServerNode(nodeType: ServerNodeType): any {
  return axios({
    url: `/monitor/${nodeType}`,
    method: 'get'
  })
}

export function queryWorkflowExecutors(masterAddress: string): any {
  return axios({
    url: '/monitor/masters/workflow-executors',
    method: 'get',
    params: { masterAddress }
  })
}

export function queryTaskExecutors(serverAddress: string): any {
  return axios({
    url: '/monitor/workers/task-executors',
    method: 'get',
    params: { serverAddress }
  })
}

export function querySeatunnelCluster(): any {
  return axios({
    url: '/monitor/seatunnel-cluster',
    method: 'get'
  })
}

export function savepointSeatunnelJob(jobId: string): any {
  return axios({
    url: `/monitor/seatunnel-cluster/jobs/${encodeURIComponent(
      jobId
    )}/savepoint`,
    method: 'post'
  })
}

// the chosen jobs, all the running jobs without them
export function savepointSeatunnelCluster(jobIds?: string[]): any {
  return axios({
    url: '/monitor/seatunnel-cluster/savepoint',
    method: 'post',
    data: jobIds && jobIds.length ? { jobIds: jobIds.join(',') } : {}
  })
}

export function querySeatunnelRestoreCandidates(): any {
  return axios({
    url: '/monitor/seatunnel-cluster/restore-candidates',
    method: 'get'
  })
}

export function restoreSeatunnelCluster(workflowInstanceIds: number[]): any {
  return axios({
    url: '/monitor/seatunnel-cluster/restore',
    method: 'post',
    data: { workflowInstanceIds: workflowInstanceIds.join(',') }
  })
}

export function queryKafkaLag(all: boolean): any {
  return axios({
    url: '/monitor/kafka-lag',
    method: 'get',
    params: { all }
  })
}
