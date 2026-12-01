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

import { computed, defineComponent, h, PropType, reactive, ref } from 'vue'
import {
  NButton,
  NIcon,
  NInput,
  NPopover,
  NTag,
  NTooltip,
  NTree,
  TreeOption
} from 'naive-ui'
import {
  ApiOutlined,
  CloseOutlined,
  CloudServerOutlined,
  ClusterOutlined,
  DatabaseOutlined,
  DownOutlined,
  FolderOutlined,
  LinkOutlined,
  MessageOutlined,
  SearchOutlined,
  TableOutlined
} from '@vicons/antd'
import { useI18n } from 'vue-i18n'
import { format } from 'date-fns'
import { browseConnection } from '@/service/modules/seatunnel-connections'
import type {
  BrowseNode,
  ConnectionRole,
  ConnectionTypeDef,
  SeatunnelConnection
} from '@/service/modules/seatunnel-connections/types'
import type { ConnectionContext } from './use-connection-context'
import styles from './connection-picker.module.scss'

const TYPE = 't:'
const CONNECTION = 'c:'
const NODE = 'n:'
// The databases loaded by Enter in the search box, at most
const MAX_SEARCH_LOADS = 20

const nodeKey = (key: string, path: string) => NODE + key + '|' + path

interface BrowseCache {
  cache: Record<string, BrowseNode[]>
  failures: Record<string, string>
}

const caches = new WeakMap<object, BrowseCache>()

/**
 * The browse results of the connections of a task: what is loaded for the source can be searched for the sink
 */
const browseCache = (context: object): BrowseCache => {
  let cache = caches.get(context)
  if (!cache) {
    cache = reactive({ cache: {}, failures: {} }) as BrowseCache
    caches.set(context, cache)
  }
  return cache
}

/**
 * @return the connection key and the path of a tree key of a browsed node
 */
const parseNodeKey = (treeKey: string) => {
  const rest = treeKey.substring(NODE.length)
  const bar = rest.indexOf('|')
  return { key: rest.substring(0, bar), path: rest.substring(bar + 1) }
}

const shortLabel = (text: string) =>
  text.length > 60 ? text.slice(0, 58) + '...' : text

/**
 * The icon of a connection or of a browsed node of the type
 */
const iconOf = (type: ConnectionTypeDef | undefined, level: number) => {
  if (!type) return DatabaseOutlined
  if (level === 0) {
    switch (type.type) {
      case 'KAFKA':
        return ClusterOutlined
      case 'HTTP':
        return ApiOutlined
      case 'WEBSOCKET':
        return LinkOutlined
      case 'S3':
        return CloudServerOutlined
      default:
        return DatabaseOutlined
    }
  }
  if (type.objectKind === 'table')
    return level === 1 ? FolderOutlined : TableOutlined
  if (type.type === 'WEBSOCKET') return MessageOutlined
  if (type.type === 'HTTP') return ApiOutlined
  return TableOutlined
}

/**
 * The choice of a connection and its objects, the way the navigator of DBeaver shows them: the types, their
 * connections, the databases or schemas, the tables (or the topics, the API paths, the subscriptions). The choice is
 * applied when the user confirms it.
 */
export default defineComponent({
  name: 'SeatunnelConnectionPicker',
  props: {
    role: {
      type: String as PropType<ConnectionRole>,
      required: true as const
    },
    context: {
      type: Object as PropType<ConnectionContext>,
      required: true as const
    },
    readonly: {
      type: Boolean,
      default: false
    },
    // A sink creating its table: a database (or schema) is chosen instead of a table
    pickDatabase: {
      type: Boolean,
      default: false
    }
  },
  setup(props) {
    const { t } = useI18n()
    const show = ref(false)
    const pattern = ref('')
    const typed = ref('')
    // The browse results by connection key and parent path, shared by the source and the sink of the task
    const { cache, failures } = browseCache(props.context)
    const pending = reactive({
      key: null as string | null,
      objects: [] as string[],
      database: ''
    })
    const expandedKeys = ref<string[]>([])

    const single = () =>
      props.role === 'SINK' ||
      props.context.typeOf(pending.key)?.type === 'HTTP'

    /**
     * A sink of a table connection creating its table: a database (or schema) of it is clicked to create the table
     * in it, its tables are checked to write into one of them
     */
    const createsIn = (type: ConnectionTypeDef | undefined) =>
      props.role === 'SINK' &&
      type?.objectKind === 'table' &&
      type?.autoCreateTable !== false

    const connection = (key: string | null): SeatunnelConnection | undefined =>
      props.context.state.connections.find((item) => item.connKey === key)

    const load = async (key: string, parent: string) => {
      const cacheKey = key + '|' + parent
      if (cache[cacheKey]) return
      try {
        cache[cacheKey] = await browseConnection(key, parent)
      } catch (e: any) {
        cache[cacheKey] = []
        failures[cacheKey] = e?.message || String(e)
      }
    }

    /**
     * The children of a node: the browsed nodes, or a hint when the listing failed or is empty
     */
    const children = (
      type: ConnectionTypeDef | undefined,
      key: string,
      parent: string,
      level: number
    ): TreeOption[] | undefined => {
      const cacheKey = key + '|' + parent
      const listed = cache[cacheKey]
      if (!listed) return undefined
      if (!listed.length) {
        return [
          {
            key: 'x:' + cacheKey,
            label: failures[cacheKey]
              ? t('project.node.ai_picker_list_failed')
              : t('project.node.ai_picker_empty'),
            isLeaf: true,
            disabled: true,
            checkboxDisabled: true,
            failure: failures[cacheKey]
          } as TreeOption
        ]
      }
      return listed.map((node) => {
        // A database of a sink creating its table is chosen, its tables are not listed
        const database = !node.leaf && props.pickDatabase
        const leaf = node.leaf || database || type?.type === 'S3'
        return {
          key: nodeKey(key, node.path),
          label: type?.type === 'WEBSOCKET' ? shortLabel(node.name) : node.name,
          title: node.name,
          earliest: node.earliest,
          isLeaf: leaf,
          checkboxDisabled: !node.leaf || props.pickDatabase,
          // A database clicked to create the table in it
          creates: !node.leaf && level === 1 && createsIn(type),
          level,
          typeDef: type,
          children: leaf ? undefined : children(type, key, node.path, level + 1)
        } as TreeOption
      })
    }

    const data = computed<TreeOption[]>(() => {
      const { state } = props.context
      return (
        state.types
          .filter((type) => type.roles.includes(props.role))
          // A new table is created in a database of a table connection
          .filter((type) => !props.pickDatabase || type.objectKind === 'table')
          .map((type) => {
            const connections = state.connections.filter(
              (item) => item.type === type.type
            )
            return {
              key: TYPE + type.type,
              label: type.label + ' (' + connections.length + ')',
              checkboxDisabled: true,
              typeDef: type,
              level: -1,
              children: connections.map(
                (item) =>
                  ({
                    key: CONNECTION + item.connKey,
                    label: item.name,
                    checkboxDisabled: true,
                    // S3: the directory is typed after the choice of the connection
                    isLeaf: type.type === 'S3',
                    typeDef: type,
                    level: 0,
                    children:
                      type.type === 'S3'
                        ? undefined
                        : children(type, item.connKey, '', 1)
                  } as TreeOption)
              )
            } as TreeOption
          })
          .filter((group) => (group.children as TreeOption[]).length)
      )
    })

    const onLoad = async (node: TreeOption) => {
      const treeKey = String(node.key)
      if (treeKey.startsWith(CONNECTION)) {
        await load(treeKey.substring(CONNECTION.length), '')
      } else if (treeKey.startsWith(NODE)) {
        const { key, path } = parseNodeKey(treeKey)
        await load(key, path)
      }
    }

    const checkedKeys = computed(() =>
      pending.key
        ? pending.objects.map((object) => nodeKey(pending.key!, object))
        : []
    )

    const selectedKeys = computed(() => {
      if (!pending.key) return []
      return pending.database
        ? [nodeKey(pending.key, pending.database)]
        : [CONNECTION + pending.key]
    })

    /**
     * Choose another connection: the objects of the former one are dropped
     */
    const switchTo = (key: string) => {
      if (pending.key && pending.key !== key && pending.objects.length) {
        window.$message.info(
          t('project.node.ai_picker_switched', {
            name: connection(key)?.name || key
          })
        )
      }
      if (pending.key !== key) {
        pending.objects = []
        pending.database = ''
      }
      pending.key = key
    }

    const onChecked = (keys: string[]) => {
      const objects = keys.filter((item) => item.startsWith(NODE))
      const added = objects.find((item) => !checkedKeys.value.includes(item))
      if (!added) {
        // Unchecked
        pending.objects = objects.map((item) => parseNodeKey(item).path)
        return
      }
      const { key, path } = parseNodeKey(added)
      switchTo(key)
      // A table is written into: no table is created
      pending.database = ''
      pending.objects = single()
        ? [path]
        : objects
            .map((item) => parseNodeKey(item))
            .filter((item) => item.key === key)
            .map((item) => item.path)
    }

    const onSelected = (keys: string[]) => {
      const selected = keys[0]
      if (!selected) return
      if (selected.startsWith(CONNECTION)) {
        switchTo(selected.substring(CONNECTION.length))
      } else if (selected.startsWith(NODE)) {
        const { key, path } = parseNodeKey(selected)
        const type = props.context.typeOf(key)
        // A database or a schema: the first level of a table connection
        if (
          (props.pickDatabase
            ? type?.objectKind === 'table'
            : createsIn(type)) &&
          (cache[key + '|'] || []).some(
            (node) => node.path === path && !node.leaf
          )
        ) {
          switchTo(key)
          pending.database = path
          pending.objects = []
        }
      }
    }

    const open = () => {
      if (props.readonly) return
      const item = props.context.selection(props.role)
      pending.key = item.connectionKey
      pending.objects = [...item.objects]
      pending.database = item.createTable ? item.newTable.split('.')[0] : ''
      pattern.value = ''
      typed.value = ''
      // The current choice is shown expanded
      const keys = new Set(expandedKeys.value)
      if (item.connectionKey) {
        const type = props.context.typeOf(item.connectionKey)
        if (type) keys.add(TYPE + type.type)
        keys.add(CONNECTION + item.connectionKey)
        load(item.connectionKey, '')
        if (type?.objectKind === 'table') {
          for (const object of item.objects) {
            const database = object.split('.')[0]
            keys.add(nodeKey(item.connectionKey, database))
            load(item.connectionKey, database)
          }
        }
      }
      expandedKeys.value = Array.from(keys)
      show.value = true
    }

    /**
     * Enter in the search box: the databases of the expanded connections are loaded to search their tables
     */
    const loadForSearch = () => {
      let loads = 0
      for (const treeKey of expandedKeys.value) {
        if (!treeKey.startsWith(CONNECTION)) continue
        const key = treeKey.substring(CONNECTION.length)
        if (props.context.typeOf(key)?.objectKind !== 'table') continue
        for (const node of cache[key + '|'] || []) {
          if (loads >= MAX_SEARCH_LOADS) return
          if (!node.leaf && !cache[key + '|' + node.path]) {
            load(key, node.path)
            loads++
          }
          const database = nodeKey(key, node.path)
          if (!expandedKeys.value.includes(database)) {
            expandedKeys.value = [...expandedKeys.value, database]
          }
        }
      }
    }

    /**
     * A name which is not listed, e.g. a topic without the list permission or a table to type
     */
    const addTyped = () => {
      const name = typed.value.trim()
      if (!name || !pending.key) return
      const type = props.context.typeOf(pending.key)
      let object = name
      if (type?.objectKind === 'table' && !name.includes('.')) {
        // A table of the database of the other objects, or of the connection
        const database =
          pending.objects[0]?.split('.')[0] ||
          connection(pending.key)?.params?.database ||
          ''
        object = database ? database + '.' + name : name
      }
      pending.objects = single()
        ? [object]
        : Array.from(new Set([...pending.objects, object]))
      typed.value = ''
    }

    const confirm = () => {
      const role = props.role
      const item = props.context.selection(role)
      if (pending.key !== item.connectionKey) {
        props.context.selectConnection(role, pending.key)
      }
      if (props.pickDatabase) {
        const name = item.newTable.split('.').slice(1).join('.')
        item.newTable = pending.database ? pending.database + '.' + name : ''
        item.objects = []
      } else if (pending.database) {
        // A table created in the database: its name is typed next to the picker, kept in the same database
        const [database, ...rest] = item.newTable.split('.')
        const name =
          item.createTable && database === pending.database
            ? rest.join('.')
            : ''
        item.createTable = true
        item.newTable = pending.database + '.' + name
        item.objects = []
      } else {
        item.createTable = false
        item.newTable = ''
        item.objects = [...pending.objects]
      }
      props.context.scheduleDescribe(role)
      show.value = false
    }

    const clear = (event: MouseEvent) => {
      event.stopPropagation()
      props.context.selectConnection(props.role, null)
    }

    /**
     * The choice shown on the button: the connection, the database and the objects
     */
    const chosen = () => {
      const item = props.context.selection(props.role)
      const conn = connection(item.connectionKey)
      if (!conn) return ''
      const type = props.context.typeOf(item.connectionKey)
      const parts = [conn.name]
      if (item.createTable) {
        const [database, ...rest] = item.newTable.split('.')
        if (database) parts.push(database)
        parts.push(
          (rest.join('.') || '?') + ' (' + t('project.node.ai_picker_new') + ')'
        )
      } else if (type?.objectKind === 'table' && item.objects.length) {
        const databases = new Set(
          item.objects.map((object) => object.split('.')[0])
        )
        if (databases.size === 1) {
          parts.push(Array.from(databases)[0])
          parts.push(
            item.objects
              .map((object) => object.split('.').slice(1).join('.'))
              .join(', ')
          )
        } else {
          parts.push(item.objects.join(', '))
        }
      } else if (type?.type === 'S3' && item.path) {
        parts.push(item.path)
      } else if (item.objects.length) {
        parts.push(
          item.objects
            .map((object) =>
              type?.type === 'WEBSOCKET' ? shortLabel(object) : object
            )
            .join(', ')
        )
      }
      return parts.join(' › ')
    }

    const renderPrefix = ({ option }: { option: TreeOption }) => {
      const level = (option as any).level as number | undefined
      // The type groups and the hints of the listing have no icon
      if (level === undefined || level < 0) return null
      return h(
        NIcon,
        { size: 14, class: styles.icon },
        { default: () => h(iconOf((option as any).typeDef, level)) }
      )
    }

    /**
     * The time of the earliest message of a topic: how long the topic keeps its messages
     */
    const renderEarliest = (earliest: number | null | undefined) => {
      if (earliest === null || earliest === undefined) return null
      if (earliest < 0) {
        return h(
          'span',
          { class: styles.hint, style: 'margin-left: 8px' },
          t('project.node.ai_picker_empty_topic')
        )
      }
      const minutes = Math.max(0, Math.floor((Date.now() - earliest) / 60000))
      const age =
        minutes >= 1440
          ? t('project.node.ai_picker_age_days', {
              n: Math.round(minutes / 144) / 10
            })
          : minutes >= 60
          ? t('project.node.ai_picker_age_hours', {
              n: Math.round(minutes / 6) / 10
            })
          : t('project.node.ai_picker_age_minutes', { n: minutes })
      return h(
        'span',
        {
          class: styles.hint,
          style: 'margin-left: 8px',
          title: t('project.node.ai_picker_earliest_tip', {
            time: format(earliest, 'yyyy-MM-dd HH:mm:ss')
          })
        },
        t('project.node.ai_picker_earliest', {
          time: format(earliest, 'yyyy-MM-dd HH:mm'),
          age
        })
      )
    }

    const renderLabel = ({ option }: { option: TreeOption }) => {
      const failure = (option as any).failure as string | undefined
      if (failure) {
        return h(NTooltip, null, {
          trigger: () =>
            h('span', { class: styles.hint }, String(option.label)),
          default: () => failure
        })
      }
      const name = h(
        'span',
        { title: (option as any).title || undefined },
        String(option.label)
      )
      const earliest = renderEarliest((option as any).earliest)
      const label = earliest ? h('span', null, [name, earliest]) : name
      if (
        (option as any).creates &&
        pending.key &&
        option.key === nodeKey(pending.key, pending.database)
      ) {
        return h('span', { class: styles['creates'] }, [
          label,
          h(
            NTag,
            { size: 'tiny', type: 'success', bordered: false },
            { default: () => t('project.node.ai_picker_new') }
          )
        ])
      }
      return label
    }

    const renderPanel = () => {
      const conn = connection(pending.key)
      return (
        <div class={styles.panel}>
          <NInput
            size='small'
            clearable
            placeholder={t('project.node.ai_picker_search')}
            value={pattern.value}
            onUpdateValue={(value: string) => (pattern.value = value)}
            onKeydown={(event: KeyboardEvent) => {
              if (event.key === 'Enter') loadForSearch()
            }}
          >
            {{
              prefix: () => (
                <NIcon>
                  <SearchOutlined />
                </NIcon>
              )
            }}
          </NInput>
          <div class={styles['search-tip']}>
            {t('project.node.ai_picker_search_tip')}
          </div>
          {props.role === 'SINK' && !props.pickDatabase && (
            <div class={styles['sink-tip']}>
              {props.context.typeOf(pending.key)?.autoCreateTable === false
                ? t('project.node.ai_picker_no_auto_create')
                : t('project.node.ai_picker_sink_hint')}
            </div>
          )}
          <div class={styles.tree}>
            <NTree
              blockLine
              checkable
              cascade={false}
              virtualScroll
              remote
              showIrrelevantNodes={false}
              pattern={pattern.value}
              data={data.value}
              expandedKeys={expandedKeys.value}
              checkedKeys={checkedKeys.value}
              selectedKeys={selectedKeys.value}
              onLoad={onLoad}
              renderPrefix={renderPrefix}
              renderLabel={renderLabel}
              // Only the objects have a checkbox, the groups and the connections are clicked
              nodeProps={({ option }: { option: TreeOption }) => ({
                class: option.checkboxDisabled ? styles['no-check'] : undefined
              })}
              style={{ height: '100%' }}
              onUpdateExpandedKeys={(keys: string[]) =>
                (expandedKeys.value = keys)
              }
              onUpdateCheckedKeys={(keys: string[]) => onChecked(keys)}
              onUpdateSelectedKeys={(keys: string[]) => onSelected(keys)}
            />
          </div>
          <div class={styles.footer}>
            <div class={styles.chosen}>
              <span class={styles['chosen-label']}>
                {t('project.node.ai_picker_selected')}
              </span>
              {conn ? (
                <span class={styles['chosen-connection']}>{conn.name} ›</span>
              ) : (
                <span class={styles.hint}>
                  {t('project.node.ai_picker_nothing')}
                </span>
              )}
              {props.pickDatabase && pending.database && (
                <NTag size='small' type='info' bordered={false}>
                  {pending.database}
                </NTag>
              )}
              {!props.pickDatabase && pending.database && (
                <NTag size='small' type='success' bordered={false}>
                  {pending.database + ' › ' + t('project.node.ai_picker_new')}
                </NTag>
              )}
              {!props.pickDatabase &&
                pending.objects.map((object) => (
                  <NTag
                    size='small'
                    type='info'
                    bordered={false}
                    closable
                    onClose={() =>
                      (pending.objects = pending.objects.filter(
                        (item) => item !== object
                      ))
                    }
                  >
                    {shortLabel(object)}
                  </NTag>
                ))}
            </div>
            <div class={styles.actions}>
              {!props.pickDatabase && (
                <NInput
                  size='small'
                  disabled={!pending.key}
                  placeholder={t('project.node.ai_picker_type_name')}
                  value={typed.value}
                  onUpdateValue={(value: string) => (typed.value = value)}
                  onKeydown={(event: KeyboardEvent) => {
                    if (event.key === 'Enter') addTyped()
                  }}
                />
              )}
              <NButton size='small' onClick={() => (show.value = false)}>
                {t('project.node.ai_picker_cancel')}
              </NButton>
              <NButton
                size='small'
                type='primary'
                disabled={!pending.key}
                onClick={confirm}
              >
                {t('project.node.ai_picker_ok')}
              </NButton>
            </div>
          </div>
        </div>
      )
    }

    return () => {
      const text = chosen()
      const type = props.context.typeOf(
        props.context.selection(props.role).connectionKey
      )
      return (
        <NPopover
          trigger='manual'
          show={show.value}
          placement='bottom-start'
          raw
          displayDirective='if'
          onClickoutside={() => (show.value = false)}
        >
          {{
            trigger: () => (
              <div
                class={[
                  styles.trigger,
                  props.readonly && styles.readonly,
                  show.value && styles.active
                ]}
                onClick={() => (show.value ? (show.value = false) : open())}
              >
                {text && (
                  <NIcon size={14} class={styles.icon}>
                    {h(iconOf(type, 0))}
                  </NIcon>
                )}
                <span class={[styles.text, !text && styles.placeholder]}>
                  {text ||
                    (props.role === 'SOURCE'
                      ? t('project.node.ai_picker_source_placeholder')
                      : t('project.node.ai_picker_sink_placeholder'))}
                </span>
                {text && !props.readonly && (
                  <NIcon size={12} class={styles.clear} onClick={clear}>
                    <CloseOutlined />
                  </NIcon>
                )}
                <NIcon size={12} class={styles.arrow}>
                  <DownOutlined />
                </NIcon>
              </div>
            ),
            default: renderPanel
          }}
        </NPopover>
      )
    }
  }
})
