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
  h,
  ref,
  reactive,
  toRefs,
  onMounted,
  onUnmounted,
  watch,
  nextTick
} from 'vue'
import { useI18n } from 'vue-i18n'
import { NIcon, NLog } from 'naive-ui'
import type { LogInst } from 'naive-ui'
import Modal from '../modal'
import {
  DownloadOutlined,
  FullscreenExitOutlined,
  FullscreenOutlined,
  SyncOutlined,
  VerticalAlignBottomOutlined,
  VerticalAlignTopOutlined
} from '@vicons/antd'
import screenfull from 'screenfull'

const props = {
  showModalRef: {
    type: Boolean as PropType<boolean>,
    default: false
  },
  logRef: {
    type: String as PropType<string>,
    default: ''
  },
  logLoadingRef: {
    type: Boolean as PropType<boolean>,
    default: false
  },
  row: {
    type: Object as PropType<any>,
    default: {}
  },
  showDownloadLog: {
    type: Boolean as PropType<boolean>,
    default: false
  },
  // Opens at the latest lines, e.g. a streaming job writes its progress at the end for days
  followTail: {
    type: Boolean as PropType<boolean>,
    default: false
  }
}

export default defineComponent({
  name: 'log-modal',
  props,
  emits: ['confirmModal', 'refreshLogs', 'downloadLogs'],
  setup(props, ctx) {
    const { t } = useI18n()

    const variables = reactive({
      isFullscreen: false
    })

    const logInstRef = ref<LogInst | null>(null)
    // Whether the log scrolls to its end while it loads, until the user scrolls to the top
    let following = false

    const scrollTo = (position: 'top' | 'bottom') => {
      nextTick(() => logInstRef.value?.scrollTo({ position, slient: true }))
    }

    const scrollToTop = () => {
      following = false
      scrollTo('top')
    }

    const scrollToBottom = () => {
      scrollTo('bottom')
    }

    watch(
      () => props.showModalRef,
      (show) => {
        following = show && props.followTail
      }
    )

    watch(
      () => props.logRef,
      (log) => {
        if (log === '') {
          // refreshed: loaded again from the beginning
          following = props.showModalRef && props.followTail
        } else if (following) {
          scrollTo('bottom')
        }
      }
    )

    const change = () => {
      variables.isFullscreen = screenfull.isFullscreen
    }

    const renderIcon = (icon: any) => {
      return () => h(NIcon, null, { default: () => h(icon) })
    }

    const confirmModal = () => {
      variables.isFullscreen = false
      ctx.emit('confirmModal', props.showModalRef)
    }

    const refreshLogs = () => {
      ctx.emit('refreshLogs', props.row)
    }

    const handleFullScreen = () => {
      screenfull.toggle(document.querySelectorAll('.logModalRef')[0])
    }

    const downloadLogs = () => {
      ctx.emit('downloadLogs', props.row)
    }

    onMounted(() => {
      screenfull.on('change', change)
    })

    onUnmounted(() => {
      screenfull.on('change', change)
    })

    return {
      t,
      logInstRef,
      scrollToTop,
      scrollToBottom,
      renderIcon,
      confirmModal,
      refreshLogs,
      downloadLogs,
      handleFullScreen,
      ...toRefs(variables)
    }
  },
  render() {
    const {
      t,
      renderIcon,
      refreshLogs,
      downloadLogs,
      isFullscreen,
      handleFullScreen,
      showDownloadLog,
      scrollToTop,
      scrollToBottom
    } = this
    return (
      <Modal
        class='logModalRef'
        title={t('project.task.view_log')}
        show={this.showModalRef}
        cancelShow={false}
        onConfirm={this.confirmModal}
        style={{ width: '60%' }}
        headerLinks={ref([
          {
            text: t('project.workflow.download_log'),
            show: showDownloadLog,
            action: downloadLogs,
            icon: renderIcon(DownloadOutlined)
          },
          {
            text: t('project.task.refresh'),
            show: true,
            action: refreshLogs,
            icon: renderIcon(SyncOutlined)
          },
          {
            text: t('project.task.log_to_top'),
            show: true,
            action: scrollToTop,
            icon: renderIcon(VerticalAlignTopOutlined)
          },
          {
            text: t('project.task.log_to_bottom'),
            show: true,
            action: scrollToBottom,
            icon: renderIcon(VerticalAlignBottomOutlined)
          },
          {
            text: isFullscreen
              ? t('project.task.cancel_full_screen')
              : t('project.task.enter_full_screen'),
            show: true,
            action: handleFullScreen,
            icon: isFullscreen
              ? renderIcon(FullscreenExitOutlined)
              : renderIcon(FullscreenOutlined)
          }
        ])}
      >
        <NLog
          ref='logInstRef'
          rows={30}
          log={this.logRef}
          loading={this.logLoadingRef}
          style={{ height: isFullscreen ? 'calc(100vh - 140px)' : '525px' }}
        />
      </Modal>
    )
  }
})
