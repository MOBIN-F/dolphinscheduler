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

import { computed, defineComponent, PropType, reactive, ref } from 'vue'
import {
  NButton,
  NCheckbox,
  NRadioButton,
  NRadioGroup,
  NTooltip,
  NIcon,
  NInput,
  NPopover,
  NSelect,
  NSpin,
  NTag
} from 'naive-ui'
import { DownOutlined, RightOutlined, SwapRightOutlined } from '@vicons/antd'
import { useI18n } from 'vue-i18n'
import { browseConnection } from '@/service/modules/seatunnel-connections'
import type {
  BrowseNode,
  CdcMode,
  ConnectionRole,
  DescribedField,
  ObjectDescription
} from '@/service/modules/seatunnel-connections/types'
import { describedFieldNames } from './use-connection-context'
import type { ConnectionContext } from './use-connection-context'
import type { AiSession } from '@/components/ai-assistant/use-ai-session'
import styles from './context-bar.module.scss'

const FILE_FORMATS = ['parquet', 'orc', 'json', 'csv', 'text']

/**
 * Optional selection of the source and the sink connections at the top of the SeaTunnel AI chat: the connection,
 * then the topics, tables, API paths or S3 directory. The fields of the selected objects are given to the AI.
 */
export default defineComponent({
  name: 'SeatunnelContextBar',
  props: {
    context: {
      type: Object as PropType<ConnectionContext>,
      required: true as const
    },
    readonly: {
      type: Boolean,
      default: false
    },
    // Sends the request to synchronize the selected source to the selected sink
    session: {
      type: Object as PropType<AiSession>
    }
  },
  setup(props) {
    const { t } = useI18n()
    // Whether the user talked with the AI, the notes of the selection changes do not count
    const chatted = () =>
      !!props.session?.state.messages.some((message) => !message.note)
    // Expanded in a new conversation until the user toggles it
    const toggled = ref<boolean | null>(null)
    const expanded = computed(() =>
      toggled.value !== null ? toggled.value : !chatted()
    )
    // Browse results by connection key and parent path
    const nodes = reactive<Record<string, BrowseNode[]>>({})
    const loading = reactive<Record<string, boolean>>({})
    // A failed listing, e.g. no list permission: the names can still be typed
    const failed = reactive<Record<string, boolean>>({})
    const parents = reactive<Record<ConnectionRole, string>>({
      SOURCE: '',
      SINK: ''
    })

    const browse = async (key: string, parent = '') => {
      const cacheKey = key + '|' + parent
      if (nodes[cacheKey] || loading[cacheKey]) return
      loading[cacheKey] = true
      try {
        nodes[cacheKey] = await browseConnection(key, parent)
      } catch (e) {
        // Not retried on every focus, the name can be typed
        nodes[cacheKey] = []
        failed[cacheKey] = true
      } finally {
        loading[cacheKey] = false
      }
    }

    /**
     * The placeholder tells the user the name can be typed when the listing failed or is empty
     */
    const typePlaceholder = (
      key: string | null,
      parent: string,
      placeholder: string
    ) => {
      const cacheKey = key + '|' + parent
      return key &&
        nodes[cacheKey] &&
        (failed[cacheKey] || !nodes[cacheKey].length)
        ? t('project.node.ai_context_type_name')
        : placeholder
    }

    const listed = (key: string | null, parent = '') =>
      key ? nodes[key + '|' + parent] || [] : []

    const isLoading = (key: string | null, parent = '') =>
      !!key && !!loading[key + '|' + parent]

    const roleLabel = (role: ConnectionRole) =>
      role === 'SOURCE'
        ? t('project.node.ai_context_source')
        : t('project.node.ai_context_sink')

    const connectionOptions = (role: ConnectionRole) => {
      const { state } = props.context
      return state.types
        .filter((type) => type.roles.includes(role))
        .map((type) => ({
          type: 'group',
          label: type.label,
          key: type.type,
          children: state.connections
            .filter((item) => item.type === type.type)
            .map((item) => ({ label: item.name, value: item.connKey }))
        }))
        .filter((group) => group.children.length)
    }

    const onConnection = (role: ConnectionRole, key: string | null) => {
      props.context.selectConnection(role, key)
      parents[role] = ''
      if (key) browse(key)
    }

    const onObjects = (role: ConnectionRole, objects: string[]) => {
      props.context.selection(role).objects = objects
      props.context.scheduleDescribe(role)
    }

    /**
     * Kafka topics or HTTP paths: one level
     */
    // A WebSocket subscription is a long JSON message, the full text is in the value and the tooltip. The topics
    // and the paths are shown in full.
    const shortLabel = (text: string) =>
      text.length > 32 ? text.slice(0, 30) + '...' : text

    const renderFlatObjects = (
      role: ConnectionRole,
      multiple: boolean,
      placeholder = t('project.node.ai_context_object'),
      short = false
    ) => {
      const item = props.context.selection(role)
      const key = item.connectionKey
      const label = (text: string) => (short ? shortLabel(text) : text)
      const options = listed(key).map((node) => ({
        label: label(node.name),
        value: node.path
      }))
      // The objects typed by the user are not listed
      item.objects
        .filter((object) => !options.some((option) => option.value === object))
        .forEach((object) =>
          options.push({ label: label(object), value: object })
        )
      return (
        <div
          class={[styles.objects, !short && styles['objects-full']]}
          title={item.objects.join('\n')}
        >
          <NSelect
            size='small'
            filterable
            tag
            multiple={multiple}
            maxTagCount={multiple && short ? 1 : undefined}
            consistentMenuWidth={short}
            menuProps={short ? undefined : { class: styles['full-menu'] }}
            disabled={props.readonly}
            loading={isLoading(key)}
            placeholder={typePlaceholder(key, '', placeholder)}
            value={multiple ? item.objects : item.objects[0] || null}
            options={options}
            onFocus={() => key && browse(key)}
            onUpdateValue={(value: string | string[] | null) =>
              onObjects(
                role,
                Array.isArray(value) ? value : value ? [value] : []
              )
            }
          />
        </div>
      )
    }

    /**
     * Databases or schemas, then tables
     */
    const renderTables = (role: ConnectionRole) => {
      const item = props.context.selection(role)
      const key = item.connectionKey
      const database =
        parents[role] ||
        (item.createTable ? item.newTable : item.objects[0] || '').split('.')[0]
      const sink = role === 'SINK'
      // e.g. Databricks: the job can not create the table, the AI gives the CREATE TABLE statement instead
      const canCreate = props.context.typeOf(key)?.autoCreateTable !== false
      const tables = listed(key, database).map((node) => ({
        label: node.name,
        value: node.path
      }))
      return (
        <div class={styles.objects}>
          <NSelect
            size='small'
            filterable
            tag
            disabled={props.readonly}
            loading={isLoading(key)}
            placeholder={typePlaceholder(
              key,
              '',
              t('project.node.ai_context_database')
            )}
            value={database || null}
            options={listed(key).map((node) => ({
              label: node.name,
              value: node.path
            }))}
            onFocus={() => key && browse(key)}
            onUpdateValue={(value: string) => {
              parents[role] = value
              if (key) browse(key, value)
              item.newTable = item.createTable ? value + '.' : item.newTable
              onObjects(role, [])
            }}
          />
          {sink && item.createTable ? (
            <NInput
              size='small'
              disabled={props.readonly}
              placeholder={t('project.node.ai_context_new_table')}
              value={item.newTable.split('.').slice(1).join('.')}
              onUpdateValue={(value: string) => {
                item.newTable = database + '.' + value
                props.context.scheduleDescribe(role)
              }}
            />
          ) : (
            <NSelect
              size='small'
              filterable
              tag
              multiple={!sink}
              maxTagCount='responsive'
              disabled={props.readonly || !database}
              loading={isLoading(key, database)}
              placeholder={typePlaceholder(
                key,
                database,
                t('project.node.ai_context_table')
              )}
              value={sink ? item.objects[0] || null : item.objects}
              options={tables}
              onFocus={() => key && database && browse(key, database)}
              onUpdateValue={(value: string | string[] | null) =>
                onObjects(
                  role,
                  // A typed table name gets the database, e.g. orders -> shop.orders
                  (Array.isArray(value) ? value : value ? [value] : []).map(
                    (table) =>
                      table.startsWith(database + '.')
                        ? table
                        : database + '.' + table
                  )
                )
              }
            />
          )}
          {sink && canCreate && (
            <NCheckbox
              size='small'
              disabled={props.readonly}
              checked={item.createTable}
              onUpdateChecked={(checked: boolean) => {
                item.createTable = checked
                item.newTable = checked && database ? database + '.' : ''
                onObjects(role, [])
              }}
            >
              {t('project.node.ai_context_create_table')}
            </NCheckbox>
          )}
        </div>
      )
    }

    /**
     * The target directory of an S3 sink, browsed one level at a time
     */
    const renderS3 = (role: ConnectionRole) => {
      const item = props.context.selection(role)
      const key = item.connectionKey
      const parent = item.path
      return (
        <div class={styles.objects}>
          <NInput
            size='small'
            disabled={props.readonly}
            placeholder='/warehouse/orders'
            value={item.path}
            onUpdateValue={(value: string) => {
              item.path = value
              props.context.scheduleDescribe(role)
            }}
          />
          <NSelect
            size='small'
            filterable
            disabled={props.readonly}
            loading={isLoading(key, parent)}
            placeholder={t('project.node.ai_context_subdirectory')}
            value={null}
            options={listed(key, parent).map((node) => ({
              label: node.name + '/',
              value: node.path
            }))}
            onFocus={() => key && browse(key, parent)}
            onUpdateValue={(value: string) => {
              item.path = value
              if (key) browse(key, value)
              props.context.scheduleDescribe(role)
            }}
          />
          <NSelect
            size='small'
            disabled={props.readonly}
            value={item.fileFormat}
            options={FILE_FORMATS.map((format) => ({
              label: format,
              value: format
            }))}
            onUpdateValue={(value: string) => {
              item.fileFormat = value
              props.context.scheduleDescribe(role)
            }}
          />
        </div>
      )
    }

    /**
     * The constraints of a column, or whether a field of the messages may be missing
     */
    const renderAttributes = (field: DescribedField, column: boolean) => {
      const tags = []
      if (field.primaryKey) {
        tags.push(
          <NTag size='tiny' type='info' bordered={false}>
            {t('project.node.ai_field_primary_key')}
          </NTag>
        )
      }
      if (column && !field.nullable) {
        // A column which must be written
        tags.push(
          <NTag
            size='tiny'
            type={field.hasDefault ? 'default' : 'warning'}
            bordered={false}
          >
            {t('project.node.ai_field_not_null')}
          </NTag>
        )
      }
      if (field.hasDefault) {
        tags.push(
          <NTag size='tiny' bordered={false}>
            {t('project.node.ai_field_has_default')}
          </NTag>
        )
      }
      if (!column && field.nullable) {
        tags.push(
          <NTag size='tiny' bordered={false}>
            {t('project.node.ai_field_nullable')}
          </NTag>
        )
      }
      return tags
    }

    const renderDescriptions = (descriptions: ObjectDescription[]) =>
      descriptions.map((description) => (
        <div class={styles.description} key={description.object}>
          <div class={styles['description-title']}>
            {description.object} · {description.format}
            {description.rowCount != null
              ? ' · ' +
                t('project.node.ai_context_rows', {
                  n: description.rowCount.toLocaleString()
                })
              : ''}
            {description.partitions != null
              ? ' · ' +
                t('project.node.ai_context_partitions', {
                  n: description.partitions
                })
              : ''}
            {description.recordPath && description.recordPath !== '$'
              ? ' · ' + description.recordPath
              : ''}
          </div>
          {description.note && (
            <div class={styles['description-note']}>{description.note}</div>
          )}
          <table class={styles.fields}>
            <thead>
              <tr>
                <th>{t('project.node.ai_field_name')}</th>
                <th>{t('project.node.ai_field_type')}</th>
                <th>{t('project.node.ai_field_attributes')}</th>
                <th>{t('project.node.ai_field_sample')}</th>
              </tr>
            </thead>
            <tbody>
              {description.fields.map((field) => (
                <tr key={field.name}>
                  <td>{field.name}</td>
                  <td>{field.type}</td>
                  <td class={styles.attributes}>
                    {renderAttributes(field, description.format === 'table')}
                  </td>
                  <td class={styles.sample}>
                    {field.sample || field.note || ''}
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
          {!!description.samples?.length && (
            <details>
              <summary>{t('project.node.ai_context_samples')}</summary>
              <pre class={styles.samples}>
                {description.samples.join('\n\n')}
              </pre>
            </details>
          )}
        </div>
      ))

    /**
     * @return why the synchronization can not be requested, empty when it can
     */
    const syncBlocker = () => {
      const { context, session } = props
      if (!session) return ''
      const { state } = session
      if (props.readonly || state.readonly) return ' '
      if (!context.selection('SOURCE').connectionKey) {
        return t('project.node.ai_sync_need_source')
      }
      if (!context.selection('SINK').connectionKey) {
        return t('project.node.ai_sync_need_sink')
      }
      if (
        context.selection('SOURCE').describing ||
        context.selection('SINK').describing
      ) {
        return t('project.node.ai_sync_describing')
      }
      if (state.sending || state.loading || state.pendingMessageId !== null) {
        return ' '
      }
      return ''
    }

    const sync = () => {
      const { context, session } = props
      if (!session || syncBlocker()) return
      const text = t('project.node.ai_sync_message', {
        source: context.summary('SOURCE'),
        sink: context.summary('SINK')
      })
      // A config was already discussed, it is generated again for the selection
      session.send(
        chatted() ? text + t('project.node.ai_sync_regenerate') : text
      )
      toggled.value = false
    }

    const renderSyncButton = (small: boolean) => {
      const blocker = syncBlocker()
      return (
        <NButton
          size={small ? 'tiny' : 'small'}
          type='primary'
          block={!small}
          secondary={small}
          disabled={!!blocker}
          loading={!small && !!props.session?.state.sending}
          onClick={(event: MouseEvent) => {
            // The header toggles the bar on click
            event.stopPropagation()
            sync()
          }}
        >
          {{
            icon: () => (
              <NIcon>
                <SwapRightOutlined />
              </NIcon>
            ),
            default: () =>
              small
                ? t('project.node.ai_sync_short')
                : t('project.node.ai_sync_button')
          }}
        </NButton>
      )
    }

    const renderStatus = (role: ConnectionRole) => {
      const item = props.context.selection(role)
      if (item.describing) return <NSpin size={14} />
      if (item.error) {
        return (
          <NTag size='small' type='error' bordered={false}>
            {item.error}
          </NTag>
        )
      }
      const count = item.descriptions.reduce(
        (total, description) => total + description.fields.length,
        0
      )
      if (!item.descriptions.length) return null
      return (
        <NPopover
          trigger='click'
          placement='bottom-end'
          scrollable
          style={{ maxHeight: '420px', maxWidth: '560px' }}
        >
          {{
            trigger: () => (
              <NTag
                size='small'
                type='info'
                bordered={false}
                class={styles.clickable}
              >
                {t('project.node.ai_context_fields', { n: count })}
              </NTag>
            ),
            default: () => renderDescriptions(item.descriptions)
          }}
        </NPopover>
      )
    }

    const CDC_MODES: CdcMode[] = ['INITIAL', 'INCREMENTAL', 'SNAPSHOT']

    /**
     * The prerequisites of CDC on the database: one tag when they are met, one tag per problem otherwise
     */
    const renderCdcChecks = (role: ConnectionRole) => {
      const item = props.context.selection(role)
      if (item.cdcChecking) return <NSpin size={14} />
      const problems = item.cdcChecks.filter((check) => check.level !== 'ok')
      if (!item.cdcChecks.length) return null
      if (!problems.length) {
        return (
          <NTag size='small' type='success' bordered={false}>
            {t('project.node.ai_cdc_checks_ok')}
          </NTag>
        )
      }
      return problems.map((check) => (
        <NPopover trigger='hover' style={{ maxWidth: '520px' }}>
          {{
            trigger: () => (
              <NTag
                size='small'
                type={check.level === 'error' ? 'error' : 'warning'}
                bordered={false}
                class={styles.clickable}
              >
                {(check.level === 'error' ? '✗ ' : '⚠ ') +
                  t('project.node.ai_cdc_check_' + check.item, {
                    value: check.value
                  })}
              </NTag>
            ),
            default: () => (
              <div>
                <div>
                  {t('project.node.ai_cdc_check_' + check.item + '_tip', {
                    value: check.value
                  })}
                </div>
                {check.hint && <pre class={styles.samples}>{check.hint}</pre>}
              </div>
            )
          }}
        </NPopover>
      ))
    }

    /**
     * The DDL of the source applied to the sink: MySQL-CDC only (SeaTunnel 2.3.13)
     */
    const renderSchemaChanges = (role: ConnectionRole) => {
      const item = props.context.selection(role)
      const mysql = props.context.typeOf(item.connectionKey)?.type === 'MYSQL'
      return (
        <NTooltip>
          {{
            trigger: () => (
              <NCheckbox
                size='small'
                disabled={props.readonly || !mysql}
                checked={mysql && item.schemaChanges}
                onUpdateChecked={(checked: boolean) =>
                  props.context.setSchemaChanges(role, checked)
                }
              >
                {t('project.node.ai_cdc_schema_changes')}
              </NCheckbox>
            ),
            default: () =>
              mysql
                ? t('project.node.ai_cdc_schema_changes_tip')
                : t('project.node.ai_cdc_schema_changes_unsupported')
          }}
        </NTooltip>
      )
    }

    const renderCdc = (role: ConnectionRole) => {
      const item = props.context.selection(role)
      return (
        <div class={styles.cdc}>
          <span class={styles['keys-label']}>
            {t('project.node.ai_cdc_read')}
          </span>
          <NRadioGroup
            size='small'
            disabled={props.readonly}
            value={item.cdcMode ? 'CDC' : 'JDBC'}
            onUpdateValue={(value: string) =>
              props.context.setCdcMode(role, value === 'CDC' ? 'INITIAL' : null)
            }
          >
            <NRadioButton value='JDBC'>
              {t('project.node.ai_cdc_jdbc')}
            </NRadioButton>
            <NRadioButton value='CDC'>
              {t('project.node.ai_cdc_cdc')}
            </NRadioButton>
          </NRadioGroup>
          {item.cdcMode && (
            <NRadioGroup
              size='small'
              disabled={props.readonly}
              value={item.cdcMode}
              onUpdateValue={(value: CdcMode) =>
                props.context.setCdcMode(role, value)
              }
            >
              {CDC_MODES.map((mode) => (
                <NTooltip>
                  {{
                    trigger: () => (
                      <NRadioButton value={mode}>
                        {t('project.node.ai_cdc_mode_' + mode.toLowerCase())}
                      </NRadioButton>
                    ),
                    default: () =>
                      t(
                        'project.node.ai_cdc_mode_' +
                          mode.toLowerCase() +
                          '_tip'
                      )
                  }}
                </NTooltip>
              ))}
            </NRadioGroup>
          )}
          {item.cdcMode &&
            item.cdcMode !== 'SNAPSHOT' &&
            renderSchemaChanges(role)}
          {item.cdcMode && item.cdcMode !== 'SNAPSHOT' && renderCdcChecks(role)}
        </div>
      )
    }

    const renderRole = (role: ConnectionRole) => {
      const item = props.context.selection(role)
      const type = props.context.typeOf(item.connectionKey)
      // The topics and the paths take a line of their own
      const fullObjects = type?.objectKind === 'topic' || type?.type === 'HTTP'
      // The read by change data capture of a MySQL or PostgreSQL source
      const cdc = role === 'SOURCE' && !!type?.cdc && !!item.connectionKey
      // The key of the rows, once the fields of the source are known
      const fieldNames =
        role === 'SOURCE' && !item.describing
          ? describedFieldNames(item.descriptions)
          : []
      return (
        <div
          class={[
            styles.role,
            (fullObjects || fieldNames.length > 0 || cdc) && styles['role-wrap']
          ]}
        >
          <span class={styles.label}>{roleLabel(role)}</span>
          <NSelect
            class={styles.connection}
            size='small'
            clearable
            filterable
            disabled={props.readonly}
            placeholder={t('project.node.ai_context_connection')}
            value={item.connectionKey}
            options={connectionOptions(role) as any}
            onUpdateValue={(value: string | null) => onConnection(role, value)}
          />
          {type?.objectKind === 'table' && renderTables(role)}
          {type?.objectKind === 'topic' &&
            renderFlatObjects(role, role === 'SOURCE')}
          {type?.type === 'HTTP' && renderFlatObjects(role, false)}
          {type?.type === 'WEBSOCKET' &&
            renderFlatObjects(
              role,
              true,
              t('project.node.ai_context_subscription'),
              true
            )}
          {type?.type === 'S3' && renderS3(role)}
          <span class={styles.status}>{renderStatus(role)}</span>
          {fieldNames.length > 0 && (
            <div class={styles.keys}>
              <span class={styles['keys-label']}>
                {t('project.node.ai_context_keys')}
              </span>
              <NSelect
                size='small'
                multiple
                filterable
                clearable
                disabled={props.readonly}
                placeholder={t('project.node.ai_context_keys_placeholder')}
                value={item.keyFields}
                options={fieldNames.map((name) => ({
                  label: name,
                  value: name
                }))}
                onUpdateValue={(keys: string[]) =>
                  props.context.setKeyFields(role, keys)
                }
              />
            </div>
          )}
          {cdc && renderCdc(role)}
        </div>
      )
    }

    return () => {
      const { context } = props
      if (!context.state.connections.length) return null
      const source = context.summary('SOURCE')
      const sink = context.summary('SINK')
      return (
        <div class={styles['context-bar']}>
          <div
            class={styles.header}
            onClick={() => (toggled.value = !expanded.value)}
          >
            <NIcon size={12}>
              {expanded.value ? <DownOutlined /> : <RightOutlined />}
            </NIcon>
            <span class={styles.title}>
              {t('project.node.ai_context_title')}
            </span>
            <span class={styles.summary}>
              {source || sink
                ? [
                    source && `${roleLabel('SOURCE')}: ${source}`,
                    sink && `${roleLabel('SINK')}: ${sink}`
                  ]
                    .filter(Boolean)
                    .join('  ·  ')
                : t('project.node.ai_context_none')}
            </span>
            {props.session && !expanded.value && (
              <span class={styles['header-sync']}>
                {renderSyncButton(true)}
              </span>
            )}
          </div>
          {expanded.value && (
            <div class={styles.body}>
              {renderRole('SOURCE')}
              {renderRole('SINK')}
              {props.session && !props.readonly && (
                <div class={styles.sync}>
                  {renderSyncButton(false)}
                  {syncBlocker().trim() && (
                    <div class={styles['sync-tip']}>{syncBlocker()}</div>
                  )}
                </div>
              )}
            </div>
          )}
        </div>
      )
    }
  }
})
