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

type ConnectionRole = 'SOURCE' | 'SINK'

interface ConnectionField {
  key: string
  label: string
  labelZh: string
  input: 'text' | 'password' | 'number' | 'select' | 'textarea'
  required: boolean
  secret: boolean
  defaultValue: string
  options: string[]
  showWhen: Record<string, string[]>
}

interface ConnectionTypeDef {
  type: string
  label: string
  roles: ConnectionRole[]
  objectKind: 'topic' | 'table' | 'path' | 'subscription'
  /** Whether the job can create a sink table which does not exist */
  autoCreateTable?: boolean
  /** Whether a source can be read by change data capture (MySQL-CDC, Postgres-CDC) */
  cdc?: boolean
  fields: ConnectionField[]
}

/**
 * What a CDC source synchronizes: the existing rows then the changes, the changes only, the existing rows only
 */
type CdcMode = 'INITIAL' | 'INCREMENTAL' | 'SNAPSHOT'

/**
 * A prerequisite of change data capture on the database, e.g. the binlog format
 */
interface CdcCheckItem {
  item: string
  level: 'ok' | 'warning' | 'error'
  value: string
  hint: string
}

interface SeatunnelConnection {
  id: number
  code: number
  connKey: string
  name: string
  type: string
  description?: string
  params: Record<string, string>
  secretsSet: string[]
  updateUserName?: string
  updateTime?: string
}

interface SeatunnelConnectionReq {
  connKey: string
  name: string
  type: string
  description?: string
  params: Record<string, string>
  secrets: Record<string, string>
}

interface BrowseNode {
  name: string
  path: string
  leaf: boolean
  // the time of the earliest message of a Kafka topic in epoch milliseconds, -1 for an empty topic
  earliest?: number | null
}

interface DescribedField {
  name: string
  type: string
  nullable: boolean
  primaryKey: boolean
  sample?: string
  note?: string
  // A column with a default value or auto increment, it can be left out of an insert
  hasDefault?: boolean
}

interface ObjectDescription {
  object: string
  format: string
  fields: DescribedField[]
  recordPath?: string | null
  note?: string
  /**
   * Raw messages or response, shown to the user only, not sent to the AI and not saved
   */
  samples?: string[]
  // The estimated rows of a table, the partitions of a topic: they decide the parallelism
  rowCount?: number | null
  partitions?: number | null
}

type KafkaPeekPosition = 'LATEST' | 'EARLIEST' | 'TIMESTAMP' | 'OFFSET'

interface KafkaPeekRequest {
  topic: string
  position: KafkaPeekPosition
  timestamp?: number
  partition?: number
  offset?: number
  count: number
}

interface KafkaPeekedMessage {
  partition: number
  offset: number
  timestamp: number
  timestampType: string | null
  key: string | null
  headers: Record<string, string>
  // the value with the personal data masked, the start of a binary value in hexadecimal
  value: string | null
  format: 'json' | 'text' | 'binary'
  valueBytes: number
  truncated: boolean
}

interface KafkaPeekResult {
  topic: string
  partitions: number
  ranges: { partition: number; earliest: number; end: number }[]
  messages: KafkaPeekedMessage[]
  fields: DescribedField[]
  note: string | null
}

export {
  KafkaPeekPosition,
  KafkaPeekRequest,
  KafkaPeekedMessage,
  KafkaPeekResult,
  CdcCheckItem,
  CdcMode,
  ConnectionRole,
  ConnectionField,
  ConnectionTypeDef,
  SeatunnelConnection,
  SeatunnelConnectionReq,
  BrowseNode,
  DescribedField,
  ObjectDescription
}
