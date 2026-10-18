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

export type SyncDirection = '' | 'SOURCE' | 'SINK'

export type SyncMode = 'LITERAL' | 'REGEX' | 'SQL' | 'PARAM' | 'UNKNOWN'

export interface SyncQuery {
  direction?: SyncDirection
  categories?: string[]
  address?: string
  connKey?: string
  keyword?: string
  projectCode?: number
  releaseState?: number
  mode?: SyncMode
  stale?: number
  fold?: boolean
}

export interface SyncRelation {
  id: number
  taskCode: number
  projectCode: number
  workflowCode?: number
  sourceCategory: string
  sourcePlugin: string
  sourceConnKey?: string
  sourceAddress?: string
  sourceDatabaseName?: string
  sourceObjectName?: string
  sourceRule?: string
  sourceMode: SyncMode
  sinkCategory: string
  sinkPlugin: string
  sinkConnKey?: string
  sinkAddress?: string
  sinkDatabaseName?: string
  sinkObjectName?: string
  sinkRule?: string
  sinkMode: SyncMode
  /** 0 refreshed, 1 kept from an earlier refresh, 2 regular expression not expanded */
  stale: number
  taskName: string
  taskVersion: number
  workflowName?: string
  releaseState?: number
  projectName?: string
  refreshStatus?: 'OK' | 'PARTIAL' | 'FAILED'
  refreshTaskVersion?: number
  refreshMessage?: string
  refreshTime?: string
  configChanged: boolean
  foldedCount: number
  lastRunState?: string
  lastRunStartTime?: string
  lastRunEndTime?: string
  success7d: number
  failure7d: number
  success30d: number
  failure30d: number
}

export interface SyncRelationPage {
  totalList: SyncRelation[]
  total: number
}

export interface InstanceStat {
  category: string
  address: string
  connKey?: string
  taskCount: number
  sourceObjectCount: number
  sinkObjectCount: number
}

export interface ObjectStat {
  category: string
  address: string
  database?: string
  object: string
  taskCount: number
}

export interface SyncSummary {
  taskCount: number
  onlineTaskCount: number
  sourceObjectCount: number
  sinkObjectCount: number
  instanceCount: number
  outdatedTaskCount: number
  problemTaskCount: number
  lastRefreshTime?: string
  instances: InstanceStat[]
  topObjects: ObjectStat[]
}

export interface SyncFilters {
  categories: string[]
  instances: { category: string; address: string; connKey?: string }[]
  connKeys: string[]
  projects: { code: number; name: string }[]
}

export interface SyncRefreshResult {
  taskCount: number
  okCount: number
  partialCount: number
  failedCount: number
  relationCount: number
  millis: number
  problems: string[]
}
