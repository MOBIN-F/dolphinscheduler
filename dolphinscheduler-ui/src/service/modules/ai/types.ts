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

import type {
  CdcMode,
  ObjectDescription
} from '@/service/modules/seatunnel-connections/types'

interface AiStatus {
  enabled: boolean
  seatunnelEngineValidation: boolean
  seatunnelVersion: string
}

interface AiConversationQuery {
  projectCode: number
  taskCode: number
  assistant: string
}

/**
 * A saved message, the generated scripts and the checkpoints are not saved
 */
interface SavedMessage {
  role: 'user' | 'assistant'
  content: string
  userName?: string
  time?: number
  /**
   * A note of a user action, e.g. the selected source was changed
   */
  note?: boolean
  /**
   * The progress steps, without the details
   */
  steps?: {
    kind: string
    state: string
    args?: Record<string, any>
    result?: Record<string, any>
    millis?: number
  }[]
  proposalState?: string
  valid?: boolean
  fixAttempts?: number
  error?: string
}

/**
 * The connection selected for the source or the sink, without the raw samples
 */
interface ConnectionSelectionReq {
  connectionKey: string
  objects: string[]
  newTable?: string
  path?: string
  fileFormat?: string
  descriptions?: Omit<ObjectDescription, 'samples'>[]
  // A MySQL or PostgreSQL source read by change data capture, empty for a Jdbc read
  cdcMode?: CdcMode
  // With CDC of MySQL: apply the DDL of the source tables to the sink tables
  schemaChanges?: boolean
}

interface ConnectionContextReq {
  source?: ConnectionSelectionReq | null
  sink?: ConnectionSelectionReq | null
}

interface AiConversation {
  messages: SavedMessage[]
  updateTime: string | null
  updateUserName: string | null
  context?: ConnectionContextReq | null
}

export {
  AiStatus,
  AiConversationQuery,
  SavedMessage,
  AiConversation,
  ConnectionSelectionReq,
  ConnectionContextReq
}

/**
 * The description of a schedule and the current settings of the form
 */
export interface ScheduleSuggestReq {
  text: string
  timezoneId?: string
  crontab?: string
  startTime?: string
  endTime?: string
}

/**
 * The settings understood by the AI, the fields not mentioned are null, or a question
 */
export interface ScheduleSuggestion {
  crontab: string | null
  startTime: string | null
  endTime: string | null
  timezoneId: string | null
  description: string | null
  question: string | null
  nextTimes: string[]
}

/**
 * The fields of a SeaTunnel config from the sources to the sinks
 */
export interface SeatunnelLineageReq {
  projectCode: number
  taskCode?: number
  script: string
  connections?: ConnectionContextReq | null
}

export type LineageStatus =
  | 'OK'
  | 'CONVERTED'
  | 'TYPE_MISMATCH'
  | 'MISSING_REQUIRED'
  | 'MISSING_OPTIONAL'
  | 'DEFAULTED'
  | 'NOT_A_COLUMN'
  | 'NAME_MISMATCH'
  | 'UNKNOWN'

export interface LineageSourceField {
  plugin: string | null
  path: string
  type: string | null
}

export interface LineageStep {
  plugin: string
  // rename, convert, expression, copy or metadata
  kind: string
  expression: string | null
  type: string | null
}

export interface ColumnMapping {
  column: string
  columnType: string | null
  schemaType: string | null
  primaryKey: boolean
  required: boolean
  source: LineageSourceField | null
  steps: LineageStep[]
  fieldType: string | null
  status: LineageStatus
  message: string | null
}

export interface SinkLineage {
  plugin: string
  location: string
  table: string | null
  // the registered connection the sink references and the table read with it
  connection: string | null
  object: string | null
  existingTable: boolean
  // columns: by the names; positional: to the ? of a custom query by the position; named: to its :name
  binding: 'columns' | 'positional' | 'named' | 'unknown'
  columns: ColumnMapping[]
  unwritten: LineageSourceField[]
  known: boolean
}

export interface FieldLineage {
  sinks: SinkLineage[]
  notes: string[]
}
