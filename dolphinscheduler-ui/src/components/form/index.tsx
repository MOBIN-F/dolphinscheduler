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

import {
  defineComponent,
  PropType,
  toRefs,
  h,
  nextTick,
  ref,
  unref,
  VNode
} from 'vue'
import {
  NSpin,
  NGrid,
  NForm,
  NFormItemGi,
  FormRules,
  NIcon,
  NTooltip,
  NButton
} from 'naive-ui'
import { LeftOutlined, RightOutlined } from '@vicons/antd'
import { useForm } from './use-form'
import styles from './index.module.scss'
import type { GridProps, IFormItem, IMeta } from './types'

const props = {
  meta: {
    type: Object as PropType<IMeta>,
    default: {},
    required: true
  },
  layout: {
    type: Object as PropType<GridProps>
  },
  loading: {
    type: Boolean as PropType<boolean>,
    default: false
  },
  // Paths of the elements rendered in the left column, the others are rendered in the right column
  splitPaths: {
    type: Array as PropType<string[]>,
    default: () => []
  },
  // Three columns: the other elements | middle | the split elements
  middle: {
    type: Function as PropType<() => VNode | null>
  },
  // Rendered instead of the split elements when it returns a node, the split elements stay mounted
  splitOverlay: {
    type: Function as PropType<() => VNode | null>
  },
  // Rendered above the split elements, e.g. the buttons of the script editor
  splitHeader: {
    type: Function as PropType<() => VNode | null>
  },
  // Three columns: paths of the elements rendered above the middle, e.g. the name
  middlePaths: {
    type: Array as PropType<string[]>,
    default: () => []
  },
  // Three columns: the settings column is collapsed at first, a rail with the title and the tip expands it
  collapsibleSettings: {
    type: Object as PropType<CollapsibleSettings>
  }
}

export interface CollapsibleSettings {
  title: string
  tip: string
}

const Form = defineComponent({
  name: 'DSForm',
  props,
  setup(props, { expose }) {
    const { state, ...rest } = useForm()
    const settingsCollapsed = ref(true)
    // The paths of the elements in the settings column, set by the render
    const settingsPaths = new Set<string>()
    expose({
      ...rest,
      // A collapsed settings column is expanded to show the fields failing the validation, the first one is
      // scrolled into view. The arguments of NForm.validate: the callback, the rules to apply
      validate: async (...args: unknown[]) => {
        try {
          await state.formRef.validate(...args)
        } catch (errors) {
          const fields = (Array.isArray(errors) ? errors : [])
            .flat()
            .map((error: { field?: string }) => error?.field)
          if (fields.some((field) => field && settingsPaths.has(field))) {
            settingsCollapsed.value = false
            nextTick(() =>
              document
                .querySelector(
                  `.${styles.settings} .n-form-item-feedback--error`
                )
                ?.scrollIntoView({ block: 'center', behavior: 'smooth' })
            )
          }
          throw errors
        }
      }
    })
    return { ...toRefs(state), settingsCollapsed, settingsPaths }
  },
  render(props: {
    meta: IMeta
    layout?: GridProps
    loading?: boolean
    splitPaths?: string[]
    middle?: () => VNode | null
    splitOverlay?: () => VNode | null
    splitHeader?: () => VNode | null
    middlePaths?: string[]
    collapsibleSettings?: CollapsibleSettings
    // The setup state, the render gets the component proxy
    settingsCollapsed: boolean
    settingsPaths: Set<string>
  }) {
    const {
      loading,
      layout,
      meta,
      splitPaths = [],
      middle,
      splitOverlay,
      splitHeader,
      middlePaths = [],
      collapsibleSettings,
      settingsPaths
    } = props
    const { elements = [], ...restFormProps } = meta

    const renderGrid = (items: IFormItem[]) => (
      <NGrid {...layout}>
        {items.map((element) => {
          const { span = 24, path, widget, ...formItemProps } = element

          return (
            <NFormItemGi
              {...formItemProps}
              span={unref(span) === void 0 ? 24 : unref(span)}
              path={path}
              key={path || String(Date.now() + Math.random())}
            >
              {h(widget)}
            </NFormItemGi>
          )
        })}
      </NGrid>
    )

    const leftElements = elements.filter((element) =>
      splitPaths.includes(element.path)
    )
    const otherElements = elements.filter(
      (element) => !splitPaths.includes(element.path)
    )
    const aboveMiddle =
      middle && leftElements.length
        ? otherElements.filter((element) => middlePaths.includes(element.path))
        : []
    const settingsElements = otherElements.filter(
      (element) => !aboveMiddle.includes(element)
    )
    settingsPaths.clear()
    settingsElements.forEach((element) => settingsPaths.add(element.path))
    const collapsed = !!collapsibleSettings && props.settingsCollapsed
    const setCollapsed = (value: boolean) => {
      // eslint-disable-next-line vue/no-mutating-props
      props.settingsCollapsed = value
    }
    // The hidden elements, e.g. the fields of another deploy mode, are not counted
    const settingsCount = settingsElements.filter(
      (element) => unref(element.span) !== 0
    ).length
    const renderSettings = () => (
      <div
        class={[
          styles.settings,
          collapsibleSettings && styles.collapsible,
          collapsed && styles.collapsed
        ]}
      >
        {collapsibleSettings &&
          (collapsed ? (
            <NTooltip placement='right'>
              {{
                trigger: () => (
                  <div
                    class={styles['settings-rail']}
                    onClick={() => setCollapsed(false)}
                  >
                    <NIcon size={14}>
                      <RightOutlined />
                    </NIcon>
                    <span class={styles['rail-title']}>
                      {collapsibleSettings.title}
                    </span>
                    <span class={styles['rail-count']}>{settingsCount}</span>
                  </div>
                ),
                default: () => collapsibleSettings.tip
              }}
            </NTooltip>
          ) : (
            <div class={styles['settings-header']}>
              <span>{collapsibleSettings.title}</span>
              <NButton text size='small' onClick={() => setCollapsed(true)}>
                {{
                  icon: () => (
                    <NIcon>
                      <LeftOutlined />
                    </NIcon>
                  )
                }}
              </NButton>
            </div>
          ))}
        {/* Hidden but mounted, the fields are still validated */}
        <div v-show={!collapsed}>{renderGrid(settingsElements)}</div>
      </div>
    )
    const overlay = splitOverlay ? splitOverlay() : null
    const header = splitHeader ? splitHeader() : null
    // The split elements stay mounted under the overlay, so the editor keeps its state
    const renderSplit = () => (
      <>
        {overlay}
        <div v-show={!overlay}>
          {header}
          {renderGrid(leftElements)}
        </div>
      </>
    )

    return (
      <NSpin show={loading}>
        <NForm {...restFormProps} rules={meta.rules as FormRules} ref='formRef'>
          {leftElements.length && middle ? (
            <div
              class={[
                styles.split,
                styles.three,
                collapsed && styles['settings-collapsed']
              ]}
            >
              {renderSettings()}
              <div class={styles.middle}>
                {aboveMiddle.length > 0 && (
                  <div class={styles['middle-fields']}>
                    {renderGrid(aboveMiddle)}
                  </div>
                )}
                {middle()}
              </div>
              <div class={styles.editor}>{renderSplit()}</div>
            </div>
          ) : leftElements.length ? (
            <div class={styles.split}>
              <div class={styles.left}>{renderSplit()}</div>
              <div class={styles.right}>{renderGrid(otherElements)}</div>
            </div>
          ) : (
            renderGrid(elements)
          )}
        </NForm>
      </NSpin>
    )
  }
})

export default Form
