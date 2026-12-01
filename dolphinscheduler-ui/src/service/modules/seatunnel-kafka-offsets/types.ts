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

export type KafkaStartKind = 'LATEST' | 'EARLIEST' | 'TIMESTAMP'

export interface KafkaStartPartition {
  topic: string
  partition: number
  earliest: number
  end: number
  committed: number | null
  lag: number | null
  earliestTime: number | null
  expired: boolean
}

/**
 * The start position of a Kafka source of a SeaTunnel task: the committed offsets of its consumer group
 */
export interface KafkaStartStatus {
  taskCode: number
  taskName: string
  sourceIndex: number
  consumerGroup: string
  topics: string
  connKey: string | null
  startMode: string
  fromGroupOffsets: boolean
  // why the start position can not be set
  problem: string | null
  running: boolean
  lastRunState: string | null
  initialized: boolean
  expired: boolean
  totalLag: number | null
  earliestTime: number | null
  missingTopics: string[] | null
  partitions: KafkaStartPartition[] | null
  // why the offsets could not be read
  error: string | null
}

export interface KafkaStartPlan {
  taskCode: number
  consumerGroup: string
  kind: KafkaStartKind
  timestamp: number | null
  skipped: number
  reread: number
  pending: number
  applied: boolean
  partitions: {
    topic: string
    partition: number
    committed: number | null
    target: number
    earliest: number
    end: number
  }[]
}

export interface KafkaStartRequest {
  code: number
  sourceIndex: number
  kind: KafkaStartKind
  timestamp?: number
}
