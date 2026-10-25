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
  VerticalAlignTopOutlined,
  FileTextOutlined,
  FieldTimeOutlined
} from '@vicons/antd'
import { tailLog } from '@/service/modules/log'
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
  taskInstanceId: {
    type: Number as PropType<number>,
    default: 0
  },
  // Opens following the end of the log like tail -f, e.g. a streaming job writes its progress at the end for days
  defaultTail: {
    type: Boolean as PropType<boolean>,
    default: false
  }
}

// The lines read when the following starts, and the lines kept while it goes on
const TAIL_LINES = 500
const TAIL_KEPT_LINES = 3000
const TAIL_INTERVAL_MILLIS = 2000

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
      tail.autoScroll = false
      scrollTo('top')
    }

    const scrollToBottom = () => {
      scrollTo('bottom')
    }

    // tail -f: the end of the log, then the lines appended to it
    const tail = reactive({
      on: false,
      text: '',
      loading: false,
      broken: false,
      autoScroll: true
    })
    let tailFromLine = -1
    let tailTimer: ReturnType<typeof setInterval> | undefined
    let tailBusy = false
    // A response of a stopped following is dropped
    let tailRound = 0

    const stopTail = () => {
      tailTimer && clearInterval(tailTimer)
      tailTimer = undefined
      tail.on = false
      tailRound++
    }

    const keepLastLines = (text: string) => {
      let start = text.length
      for (let i = 0; i < TAIL_KEPT_LINES && start > 0; i++) {
        start = text.lastIndexOf('\n', start - 2) + 1
      }
      return start > 0 ? text.substring(start) : text
    }

    const readTail = async () => {
      if (tailBusy || !props.taskInstanceId) return
      tailBusy = true
      const round = tailRound
      try {
        const res: any = await tailLog({
          taskInstanceId: props.taskInstanceId,
          lines: TAIL_LINES,
          fromLine: tailFromLine
        })
        if (round !== tailRound) return
        if (res.reset) {
          tail.text = keepLastLines(res.message || '')
        } else if (res.message) {
          tail.text = keepLastLines(tail.text + res.message)
        }
        tailFromLine = res.lineNum
        if ((res.reset || res.message) && tail.autoScroll) {
          scrollTo('bottom')
        }
      } catch (e) {
        if (round !== tailRound) return
        // the error is shown by the request once, the following stops until it is refreshed
        stopTail()
        tail.broken = true
      } finally {
        tailBusy = false
        if (round === tailRound) tail.loading = false
      }
    }

    const startTail = () => {
      stopTail()
      tail.on = true
      tail.text = ''
      tail.loading = true
      tail.broken = false
      tail.autoScroll = true
      tailFromLine = -1
      readTail()
      tailTimer = setInterval(readTail, TAIL_INTERVAL_MILLIS)
    }

    // the whole log, loaded by the page from the beginning
    const showWholeLog = () => {
      stopTail()
      tail.broken = false
      following = props.defaultTail
      ctx.emit('refreshLogs', props.row)
    }

    watch(
      () => props.showModalRef,
      (show) => {
        if (show && props.defaultTail && props.taskInstanceId) {
          following = false
          startTail()
        } else {
          stopTail()
          tail.text = ''
          tail.broken = false
          following = show && props.defaultTail
        }
      }
    )

    watch(
      () => props.logRef,
      (log) => {
        if (log === '') {
          // refreshed: loaded again from the beginning
          following = props.showModalRef && props.defaultTail && !tail.on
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
      if (tail.on || tail.broken) {
        startTail()
        return
      }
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
      stopTail()
    })

    return {
      t,
      tail,
      startTail,
      showWholeLog,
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
      scrollToBottom,
      tail,
      startTail,
      showWholeLog
    } = this
    const tailing = tail.on || tail.broken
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
            text: t('project.task.log_full'),
            show: tailing,
            action: showWholeLog,
            icon: renderIcon(FileTextOutlined)
          },
          {
            text: t('project.task.log_tail'),
            show: !tailing && !!this.taskInstanceId,
            action: startTail,
            icon: renderIcon(FieldTimeOutlined)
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
        {tailing && (
          <div style={{ marginBottom: '8px', fontSize: '12px', opacity: 0.75 }}>
            {tail.broken
              ? t('project.task.log_tail_failed')
              : t('project.task.log_tailing_tip', {
                  lines: TAIL_LINES,
                  seconds: TAIL_INTERVAL_MILLIS / 1000
                })}
          </div>
        )}
        <NLog
          ref='logInstRef'
          rows={30}
          log={tailing ? tail.text : this.logRef}
          loading={tailing ? tail.loading : this.logLoadingRef}
          style={{ height: isFullscreen ? 'calc(100vh - 140px)' : '525px' }}
        />
      </Modal>
    )
  }
})
