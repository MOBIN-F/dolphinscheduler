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
  getCurrentInstance,
  onMounted,
  ref,
  toRefs,
  withKeys
} from 'vue'
import styles from './index.module.scss'
import logoLight from '@/assets/images/logo-light.svg'
import {
  NInput,
  NButton,
  NSwitch,
  NForm,
  NFormItem,
  useMessage,
  NSpace,
  NDivider,
  NImage,
  NSpin
} from 'naive-ui'
import { useForm } from './use-form'
import { useTranslate } from './use-translate'
import { useLogin } from './use-login'
import { useLocalesStore } from '@/store/locales/locales'
import { useThemeStore } from '@/store/theme/theme'
import cookies from 'js-cookie'
import { useRoute } from 'vue-router'
import { ssoLoginUrl } from '@/service/modules/login'
import type {
  OAuth2Provider,
  OidcProvider
} from '@/service/modules/login/types'

const login = defineComponent({
  name: 'login',
  setup() {
    window.$message = useMessage()
    const { state, t, locale } = useForm()
    const route = useRoute()
    // Redirected back from OAuth2/OIDC with a session, skip rendering the login form
    const authType = route.query.authType
    state.ssoRedirecting =
      (authType === 'oauth2' || authType === 'oidc') && !!route.query.sessionId
    const { handleChange } = useTranslate(locale)
    const {
      handleLogin,
      handleGetOAuth2Provider,
      handleGetOidcProviders,
      oauth2Providers,
      oidcProviders,
      gotoOAuth2Page,
      handleRedirect
    } = useLogin(state)
    const localesStore = useLocalesStore()
    const themeStore = useThemeStore()

    if (themeStore.getTheme) {
      themeStore.setDarkTheme()
    }

    const trim = getCurrentInstance()?.appContext.config.globalProperties.trim

    cookies.set('language', localesStore.getLocales, { path: '/' })

    // Render the login form only after the login options are loaded, so that the form does not flash
    // when only OIDC login is enabled
    const loginOptionsLoaded = ref(false)
    let oidcProvidersLoading: Promise<void> = Promise.resolve()

    onMounted(async () => {
      if (state.ssoRedirecting) {
        await handleRedirect()
        if (state.ssoRedirecting) {
          return
        }
        // Redirect failed, fall back to the normal login form
        handleGetOAuth2Provider()
        oidcProvidersLoading = handleGetOidcProviders()
      }
      await oidcProvidersLoading.catch(() => undefined)
      loginOptionsLoaded.value = true
      const ssoLoginUrlRes = await ssoLoginUrl()
      state.loginForm.ssoLoginUrl = ssoLoginUrlRes
      if (state.loginForm.ssoLoginUrl) {
        const url = new URL(window.location.href)
        const ssoState = url.searchParams.get('state')
        const ssoCode = url.searchParams.get('code')
        if (ssoState && ssoCode) {
          state.loginForm.userName = ssoState
          state.loginForm.userPassword = ssoCode
          handleLogin()
        }
      } else {
        state.loginForm.ssoLoginUrl = ''
      }
      handleRedirect()
    })

    if (!state.ssoRedirecting) {
      handleGetOAuth2Provider()
      oidcProvidersLoading = handleGetOidcProviders()
    }
    return {
      t,
      handleChange,
      handleLogin,
      ...toRefs(state),
      localesStore,
      trim,
      oauth2Providers,
      oidcProviders,
      loginOptionsLoaded,
      gotoOAuth2Page
    }
  },
  render() {
    const showLoginForm =
      this.loginOptionsLoaded &&
      this.loginForm.ssoLoginUrl.length === 0 &&
      // Only OIDC login is allowed when OIDC authentication is enabled
      this.oidcProviders.length === 0
    if (this.ssoRedirecting) {
      return (
        <div class={styles.container}>
          <NSpin
            size='large'
            description={this.t('login.loggingIn')}
            themeOverrides={{ color: '#fff', textColor: '#fff' }}
          />
        </div>
      )
    }
    return (
      <div class={styles.container}>
        <div class={styles['language-switch']}>
          <NSwitch
            onUpdateValue={this.handleChange}
            default-value={this.localesStore.getLocales}
            checked-value='en_US'
            unchecked-value='zh_CN'
          >
            {{
              checked: () => 'en_US',
              unchecked: () => 'zh_CN'
            }}
          </NSwitch>
        </div>
        <div
          class={[
            styles['login-model'],
            !showLoginForm && styles['login-model-compact']
          ]}
        >
          <div class={styles.logo}>
            <img
              class={styles['logo-img']}
              src={logoLight}
              alt='DataNexus'
              width={180}
              height={46}
            />
          </div>
          {!showLoginForm && this.oidcProviders.length > 0 && (
            <div class={styles['login-tips']}>
              {this.t('login.ssoLoginTips')}
            </div>
          )}
          <div class={styles['form-model']} v-show={showLoginForm}>
            <NForm rules={this.rules} ref='loginFormRef'>
              <NFormItem
                label={this.t('login.userName')}
                label-style={{ color: 'black' }}
                path='userName'
              >
                <NInput
                  allowInput={this.trim}
                  class='input-user-name'
                  type='text'
                  size='large'
                  v-model={[this.loginForm.userName, 'value']}
                  placeholder={this.t('login.userName_tips')}
                  autofocus
                  onKeydown={withKeys(this.handleLogin, ['enter'])}
                />
              </NFormItem>
              <NFormItem
                label={this.t('login.userPassword')}
                label-style={{ color: 'black' }}
                path='userPassword'
              >
                <NInput
                  allowInput={this.trim}
                  class='input-password'
                  type='password'
                  size='large'
                  v-model={[this.loginForm.userPassword, 'value']}
                  placeholder={this.t('login.userPassword_tips')}
                  onKeydown={withKeys(this.handleLogin, ['enter'])}
                />
              </NFormItem>
            </NForm>
            <NButton
              class='btn-login'
              round
              type='info'
              disabled={
                !this.loginForm.userName || !this.loginForm.userPassword
              }
              style={{ width: '100%' }}
              onClick={this.handleLogin}
            >
              {this.t('login.login')}
            </NButton>
          </div>
          <div
            class={styles['form-model']}
            v-show={this.loginForm.ssoLoginUrl.length !== 0}
          >
            <a href={this.loginForm.ssoLoginUrl} style='text-decoration:none'>
              <NButton
                class='btn-login-sso'
                round
                type='info'
                style={{ width: '100%', marginTop: '30px' }}
                onClick={this.handleLogin}
              >
                {this.t('login.ssoLogin')}
              </NButton>
            </a>
          </div>
          {this.oidcProviders.length === 0 &&
            this.oauth2Providers.length > 0 && (
              <NDivider>{this.t('login.loginWithOAuth2')}</NDivider>
            )}

          {this.oauth2Providers.length > 0 && (
            <NSpace class={styles['oauth2-provider']} justify='center'>
              {this.oauth2Providers.map((e: OAuth2Provider) => {
                return e.iconUri ? (
                  <div onClick={() => this.gotoOAuth2Page(e)}>
                    <NImage
                      preview-disabled
                      width='30'
                      src={e.iconUri}
                    ></NImage>{' '}
                  </div>
                ) : (
                  <NButton onClick={() => this.gotoOAuth2Page(e)}>
                    {e.provider}
                  </NButton>
                )
              })}
            </NSpace>
          )}
          {this.oidcProviders.length > 0 && (
            <div class={styles['oidc-providers']}>
              {this.oidcProviders.map((e: OidcProvider) => {
                const authUrl = `/dolphinscheduler/oauth2/authorization/${e.id}`
                return (
                  <a href={authUrl} class={styles['oidc-provider-link']}>
                    <NButton block class={styles['oidc-provider-btn']}>
                      <div class={styles['oidc-btn-content']}>
                        {e.iconUri && (
                          <img
                            src={e.iconUri}
                            class={styles['oidc-btn-icon']}
                          />
                        )}
                        <span>{e.displayName}</span>
                      </div>
                    </NButton>
                  </a>
                )
              })}
            </div>
          )}
        </div>
      </div>
    )
  }
})

export default login
