<!--
  Licensed to the Apache Software Foundation (ASF) under one or more
  contributor license agreements.  See the NOTICE file distributed with
  this work for additional information regarding copyright ownership.
  The ASF licenses this file to You under the Apache License, Version 2.0
  (the "License"); you may not use this file except in compliance with
  the License.  You may obtain a copy of the License at

     http://www.apache.org/licenses/LICENSE-2.0

  Unless required by applicable law or agreed to in writing, software
  distributed under the License is distributed on an "AS IS" BASIS,
  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
  See the License for the specific language governing permissions and
  limitations under the License.
-->

# SeaTunnel AI 助手生产部署说明

适用版本：DolphinScheduler 3.4.2，定制分支 `dev-3.4.2-ai-seatunnel`。部署包 `ds-ai-deploy-3.4.2.tar.gz` 一次装好以下全部功能：

- AI 生成 / 修改 SeaTunnel 配置：三栏布局、校验与自动修复、对比确认、回撤 / 重做
- 聊天记录按任务保存、清空；只读查看节点时也显示三栏和历史对话
- Http 接口字段推断、查看接口响应原文
- **SeaTunnel 任务日志实时跟踪**：打开 SeaTunnel 任务的日志时，直接显示最后 500 行并每 2s 追加新输出（类似 `tail -f`），不再先加载完整日志；点“完整日志”按原方式加载全部，点“实时跟踪”切回。其他任务类型默认仍是完整日志，也可以手动切到实时跟踪
- **监控中心 → 服务管理 → Kafka 消费延迟**：列出所有 Kafka 来源的 SeaTunnel 任务（默认只看运行中），显示消费者组、topic、总 lag、lag 变化、消费速率和各分区明细，每 30s 自动刷新；停掉的任务也能看到积压了多少
- **监控中心 → 服务管理 → SeaTunnel**：查看 SeaTunnel 集群的 active master、各节点（Master / Worker / 离线）及其 CPU、堆内存、线程数，集群概况（slot、各状态作业数）和运行中的作业（读 / 写 / 提交条数，被恢复或重启过的作业会有提示），每 30s 自动刷新
- **SeaTunnel 配置（连接管理）**：在安全中心维护 Kafka / MySQL / PostgreSQL / ClickHouse / HTTP / S3 连接，并按用户授权。在 AI 助手顶部选择来源和目标后，AI 会自动读取字段并做对齐。脚本中的密码以 `${stconn.<标识>.<字段>}` 引用，任务运行时由 master 注入。

## 一、改动范围

| 服务 | 改动 | 是否需要重启 |
|---|---|---|
| api-server | 42 个 jar（新增 25 个第三方 jar、升级 14 个 AWS SDK jar，以及 ai / api / dao 三个 jar）、ui、`application.yaml` 增加 `ai:` 配置、`common.properties` 增加密钥 | 是 |
| master-server | `dolphinscheduler-master / dao / task-executor-3.4.2.jar`（运行时注入连接密码）、`common.properties` 增加密钥 | 是 |
| worker-server | `dolphinscheduler-worker / task-executor-3.4.2.jar`（服务日志中隐藏注入的密码）；替换 `plugins/task-plugins/dolphinscheduler-task-seatunnel-3.4.2-shade.jar`（Zeta master 切换后接管作业并继续输出进度、防止重复提交、流作业日志只保留开头和最近的部分） | 是 |
| alert-server | 无 | 否 |
| 数据库 | 新增 5 张表（AI 助手 3 张、同步链路 2 张），由 DBA 手动执行 SQL | — |

> master、worker 和 api-server 要一起升级。只升级 api-server 时，使用了 `${stconn...}` 引用的任务在旧 master 上运行会失败（密码不会被替换）。

## 二、部署包内容

| 文件 | 说明 |
|---|---|
| `install.sh` | 安装脚本：检查 → 备份 → 安装 → 校验，任一步失败自动还原。**不连接、不修改数据库** |
| `rollback.sh` | 回滚脚本：从备份还原 libs、ui、application.yaml，以及 `plugins/task-plugins` 中的 SeaTunnel 任务插件 |
| `api-server-libs/`、`master-server-libs/`、`worker-server-libs/` | 各服务的 jar |
| `task-plugins/` | SeaTunnel 任务插件，随 worker 安装到 `$DS_HOME/plugins/task-plugins/`（同一台机器上的各服务共用这个目录，插件参数没有变化，api、master 不需要因此重启）。上一版部署包误放在 `worker-server/libs/` 的 `dolphinscheduler-task-seatunnel-3.4.2.jar` 会被删除（保留在备份中） |
| `remove-from-api-server-libs.txt` | api-server 中要删除的 14 个旧版 AWS SDK jar |
| `ui/dolphinscheduler-ui-3.4.2-ai.tar.gz` | 新前端 |
| `application-ai.yaml` | `ai:` 配置片段 |
| `ai_tables_mysql.sql` / `ai_tables_postgresql.sql` | 新建 3 张表（`CREATE TABLE IF NOT EXISTS`，不改已有表） |
| `seatunnel_sync_tables_mysql.sql` / `seatunnel_sync_tables_postgresql.sql` | 新建同步链路的 2 张表（`CREATE TABLE IF NOT EXISTS`，可重复执行） |
| `ai_conversation_add_context_*.sql` | **只用于**之前已经建过旧版 `t_ds_ai_conversation` 的环境（例如测试环境），补 `context` 列 |
| `cleanup_task_instances_mysql.sql` | **可选，手动执行**：清理 60 天前的历史任务实例，见第九节。安装脚本不会执行它 |
| `seatunnel-metadata-exporter/` | connector 元数据导出工具 |
| `SHA256SUMS` | 文件校验和，安装脚本会自动校验 |

## 三、前置条件

| 项 | 要求 |
|---|---|
| Java | api-server 使用 **JDK 17+**（需要 JDK，用 JRE 时会跳过引擎校验）；master / worker 的 Java 版本不变 |
| SeaTunnel | api-server 所在机器安装 SeaTunnel 2.3.13，用于引擎校验，可选 |
| Bedrock | api-server 所在 EC2 的实例角色能调用 Claude，见第五节 |
| 网络 | api-server 能访问 Bedrock（`bedrock-runtime.us-east-1.amazonaws.com:443`），以及要在 AI 助手中浏览的 Kafka、数据库、S3、HTTP 接口（刷新同步链路时，也要能访问任务中用正则匹配的 Kafka 和数据库）；worker 能访问作业实际要读写的地址 |
| WebSocket（可选） | 要同步 WebSocket 数据时，每台 worker 的 SeaTunnel，以及 api-server 上用于引擎校验的 SeaTunnel，都要放入 `connector-websocket-*.jar`，并在 `connectors/plugin-mapping.properties` 末尾加一行 `seatunnel.source.WebSocket = connector-websocket`。**缺少这一行时，引擎校验仍会通过，但作业运行时报 `Plugin ... WebSocket not found`** |
| Databricks（可选） | 要读写 Databricks 时：每台 worker 的 SeaTunnel，以及 api-server 上做引擎校验的 SeaTunnel，把 `databricks-jdbc-3.4.3.jar` 放入 SeaTunnel 的 `lib` 目录；api-server 上在 `application.yaml` 中设置 `ai.connection.databricks-driver` 为该 jar 的路径（用于测试连接和浏览表，不要放进 api-server 的 libs）。Databricks 使用通用 JDBC 方言，目标表需要事先建好 |
| 工具 | 服务器上有 `unzip`，用于检查 jar 版本冲突；没有时脚本给出提示，跳过这项检查 |

## 四、部署步骤

以 `DS_HOME=/opt/dolphinscheduler-3.4.2`、SeaTunnel 安装在 `/opt/seatunnel-2.3.13` 为例。api / master / worker 不在同一台机器时，**每台机器上都执行第 1、4、5、6 步**，用 `--components` 指定该机器上的服务。

**1. 上传、解压、预检查（不做任何修改）**

```bash
tar -xzf ds-ai-deploy-3.4.2.tar.gz && cd ds-ai-deploy
./install.sh /opt/dolphinscheduler-3.4.2 --seatunnel-home /opt/seatunnel-2.3.13 --dry-run
# 分机器部署时，例如 worker 机器：./install.sh /opt/dolphinscheduler-3.4.2 --components worker --dry-run
```

此时服务还在运行，“is running” 一项报错是正常的，停服后会通过。其余项应为 `[OK]` 或可接受的 `[WARN]`。

**2. 建表（DBA 手动执行，只需一次）**

在 DolphinScheduler 元数据库中执行 `ai_tables_mysql.sql` 和 `seatunnel_sync_tables_mysql.sql`（PostgreSQL 用对应的 `*_postgresql.sql`）。执行后确认：

```sql
SELECT COUNT(*) FROM t_ds_ai_conversation;
SELECT COUNT(*) FROM t_ds_seatunnel_connection;
SELECT COUNT(*) FROM t_ds_relation_seatunnel_connection_user;
SELECT COUNT(*) FROM t_ds_seatunnel_sync_task;
SELECT COUNT(*) FROM t_ds_seatunnel_sync_relation;
```

已经部署过 AI 助手的环境，只需要再执行 `seatunnel_sync_tables_*.sql`，然后用 `--components api` 更新 api-server（master、worker 不变）。

如果之前装过测试版（`t_ds_ai_conversation` 已存在、但没有 `context` 列），再执行一次 `ai_conversation_add_context_*.sql`。

**3. 设置连接密钥（api-server 和 master 必须相同）**

连接的密码、证书用 AES 加密后存入数据库。api-server 加密，master 解密，所以两边要用同一个密钥。生成一个随机值：

```bash
openssl rand -base64 32
```

追加到 `api-server/conf/common.properties`，以及**每一台** master 的 `master-server/conf/common.properties`：

```properties
seatunnel.connection.encryption.key=<上面生成的值>
```

- 不设置也能运行，但只会用内置密钥做混淆，安全性低，脚本会给出 `[WARN]`。
- 设置后**不要再修改**，否则已保存的连接密码无法解密，需要在页面上重新填写。
- 同一台机器上 api-server 和 master 的密钥不一致时，脚本会报错。

**4. 停止服务**

```bash
/opt/dolphinscheduler-3.4.2/bin/dolphinscheduler-daemon.sh stop api-server
/opt/dolphinscheduler-3.4.2/bin/dolphinscheduler-daemon.sh stop master-server
/opt/dolphinscheduler-3.4.2/bin/dolphinscheduler-daemon.sh stop worker-server
```

**5. 安装**

```bash
./install.sh /opt/dolphinscheduler-3.4.2 --seatunnel-home /opt/seatunnel-2.3.13
```

脚本会做这几件事：
1. 再次执行全部检查，有错误就不做任何修改。检查内容包括：
   - 包完整性、版本是否为 3.4.2、服务是否已停止；
   - JDK 17、所需的 jar、密钥；
   - **jar 版本冲突**：按 jar 内的 Maven 坐标查找手动放进去的其他版本 jar，例如别的版本的 langchain4j。发现冲突时报错，确认后加 `--remove-conflicts` 删除，删除的 jar 保留在备份中。
2. 备份各服务的 `libs`，以及 api-server 的 `ui` 和 `application.yaml`，备份到 `DS_HOME/ai-backup-<时间>/`。
3. api-server：删除 14 个旧版 AWS SDK jar，拷入新 jar，替换 ui，在 `application.yaml` 末尾追加 `ai:` 配置（已有 `ai:` 段时不改）。
4. master / worker：拷入新 jar，同名文件直接覆盖。
5. 校验装好的文件。任一步失败会自动还原。

`datasync-2.17.282.jar`、`netty-nio-client-2.17.282.jar` 会保留，这是正常的。

**6. 启动服务**

先启动 master 和 worker，再启动 api-server：

```bash
/opt/dolphinscheduler-3.4.2/bin/dolphinscheduler-daemon.sh start master-server
/opt/dolphinscheduler-3.4.2/bin/dolphinscheduler-daemon.sh start worker-server
/opt/dolphinscheduler-3.4.2/bin/dolphinscheduler-daemon.sh start api-server
```

api-server 日志中应出现 `AI assistant uses AWS Bedrock in us-east-1`，并且没有 `NoSuchMethodError` 或 `ClassNotFoundException`。

## 五、Bedrock 权限（部署前由 AWS 管理员完成）

给 api-server 所在 EC2 的实例角色（例如 `<实例角色名>`，账号 `<账号ID>`）添加内联策略：

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": ["bedrock:InvokeModel", "bedrock:InvokeModelWithResponseStream"],
      "Resource": [
        "arn:aws:bedrock:us-east-1:<账号ID>:inference-profile/us.anthropic.claude-*",
        "arn:aws:bedrock:*::foundation-model/anthropic.claude-*"
      ]
    }
  ]
}
```

然后在 Bedrock 控制台（us-east-1）的 Model access 中开通 Claude Sonnet 5.5 和 Claude Haiku 5.5。验证：

```bash
aws bedrock-runtime converse --region us-east-1 --model-id us.anthropic.claude-sonnet-5-5 \
  --messages '[{"role":"user","content":[{"text":"Reply OK"}]}]'
```

## 六、部署后验证

用浏览器无痕窗口打开，避免缓存旧前端：

| # | 操作 | 预期 |
|---|---|---|
| 1 | 打开 SeaTunnel 节点 | 三栏：配置 / AI 对话 / 编辑器 |
| 2 | 在对话中描述一个同步需求 | 有进度和对比视图，校验结果为“通过”，可以接受 |
| 3 | 关闭弹窗再打开 | 显示历史对话 |
| 4 | 安全中心 → SeaTunnel配置 → 创建连接（例如 Kafka、PG），点“测试连接”。Kafka 集群按前缀授权消费者组时，填写“消费者组前缀” | 提示“连接成功” |
| 5 | 用户管理 → 授权 → SeaTunnel连接，授权给一个普通用户 | 该用户在 AI 助手顶部能看到“数据来源 / 写入目标” |
| 6 | 在 AI 助手顶部选 Kafka 集群 → topic，选 PG → 表（或勾选“自动新建表”） | 显示“字段 N 个”，点开能看到字段和数据样例 |
| 7 | 发送“把选中的 topic 同步到选中的表” | AI 不再询问地址和账号；脚本中的密码为 `"${stconn.<标识>.password}"`；字段按名称和类型对齐 |
| 7b | 不用选择栏，直接发送“把 <连接标识> 的 <topic> 同步到 <连接标识> 的 <表>” | 进度中显示“读取字段 …”，AI 自己取样，不要求提供样例；回复下方的“数据样例”中敏感字段已遮掩 |
| 8 | 保存并运行该任务 | 作业成功、数据写入；任务日志和 worker 服务日志中看不到真实密码 |
| 9 | 打开工作流实例查看该节点 | 三栏，只读，显示历史对话和选择结果 |
| 10 | 源中心 → 同步链路总览 → 刷新全部 | 列出每个 SeaTunnel 任务读取的表 / Topic 和写入的表；正则（Kafka `pattern`、Jdbc `use_regex`、CDC 的 pattern）展开成具体的表或 Topic，每个一行 |
| 10b | 安全中心 → SeaTunnel配置 → 新建 WebSocket 连接（例如地址 `wss://data-stream.binance.vision/ws`，订阅消息 `{"method":"SUBSCRIBE","params":["btcusdt@trade"],"id":1}`），点“测试连接”；再在 AI 助手中选择该连接和订阅 | 提示“连接成功”；选择栏显示推断出的字段和遮掩后的样例；AI 生成的 WebSocket source 带 `open_messages` 和 `schema` |
| 11 | 按数据源类型、实例过滤后点“导出 CSV” | CSV 内容和页面一致，可用于迁移时核对受影响的表 |
| 11b | 运行一个 SeaTunnel 流作业（Zeta，cluster 模式），在它运行时再手动运行一次同一任务 | 第二次直接失败，日志提示“集群中已有同名作业 <id> 处于 RUNNING 状态，为避免重复运行，本次不提交”；任务日志开头有一行“SeaTunnel 集群的 REST 地址：…”，列出各节点的 8080 |
| 11d | 打开一个运行中的 SeaTunnel 任务的日志 | 立即显示最后 500 行并停在底部，上方提示“实时跟踪中”，新的进度块每隔几秒自动出现；点“完整日志”加载全部日志 |
| 11e | 监控中心 → 服务管理 → Kafka 消费延迟，关闭“只看运行中” | 列出 Kafka 来源的 SeaTunnel 任务；运行中任务的总 lag 与 `kafka-consumer-groups.sh --describe --group <组>` 的结果一致；展开一行可看到各分区的最新 offset、已提交 offset 和 lag |
| 11c | 监控中心 → 服务管理 → SeaTunnel | 显示 Active Master、各节点卡片（Master / Worker）、集群概况和运行中的作业；“REST 地址”一行全部为绿色 |
| 12 | 工作流定义 → 定时，在“AI 设置定时”中输入“每个工作日早上 9 点，北京时间，从下周一开始到年底”，点“生成” | 显示表达式 `0 0 9 ? * MON-FRI *`、起止时间、时区和未来 5 次执行时间；点“应用”后填入表单 |

## 七、回滚

**方式一：完全回滚**，恢复到第一次执行 `install.sh` 之前的 libs、ui、application.yaml 和 SeaTunnel 任务插件：

```bash
# 停止 api-server / master-server / worker-server 后执行
./rollback.sh /opt/dolphinscheduler-3.4.2
# 或指定备份：./rollback.sh /opt/dolphinscheduler-3.4.2 /opt/dolphinscheduler-3.4.2/ai-backup-20261017100000
# 再启动服务
```

注意：回滚后，脚本中使用了 `${stconn...}` 引用的 SeaTunnel 任务无法运行。需要先把这些任务改回明文或任务参数，再回滚。

**方式二：只关闭 AI**：把 `application.yaml` 中的 `ai.enabled` 改为 `false`，然后重启 api-server。页面恢复为两栏；已有任务中的 `${stconn...}` 引用仍由 master 正常注入。

新增的 5 张表回滚后可以保留，不影响 DolphinScheduler。

## 八、常见问题

| 现象 | 处理 |
|---|---|
| 预检查报 `package files do not match SHA256SUMS` | 部署包上传不完整，重新上传 |
| 预检查报 `other versions of the jars to install exist` | 环境里有手动放进去的其他版本 jar。核对后加 `--remove-conflicts` 重新执行 |
| 预检查报 `... differs between api-server and master-server` | 两边的 `seatunnel.connection.encryption.key` 不一致，改成相同的值 |
| 任务失败：`SeaTunnel connection 'xxx' not found` | 连接被删除，或者 master 连接的不是同一个数据库 |
| master 日志：`Failed to decrypt the SeaTunnel connection secrets` | master 和 api-server 的密钥不一致，或者保存连接后修改过密钥 |
| AI 助手顶部没有“数据来源 / 写入目标” | 当前用户没有被授权任何连接（管理员能看到全部） |
| 测试连接报 `... needs the AI assistant to be enabled` | Kafka / HTTP 连接的浏览依赖 AI 模块，需要 `ai.enabled: true` |
| Kafka 读不到样例或作业报 `GroupAuthorizationException` | 连接没有填“消费者组前缀”，或账号没有该前缀的消费者组权限。读样例使用 `<前缀>-dolphinscheduler-ai-sample`，作业使用 `<前缀>-ds-<任务code>`；没有前缀时作业使用 `ds_seatunnel_<任务code>` |
| AI 生成的 Kafka 作业第一次运行读不到已有消息 | 调优规则默认 `start_mode = "group_offsets"` 加 `auto.offset.reset = "latest"`：首次从最新位置开始读，之后从已提交的位置继续。需要历史数据时在对话中说明“从最早开始读” |
| AI 助手的 CDC 作业引擎校验报 `Plugin ... MySQL-CDC not found` | api-server 上用于引擎校验的 SeaTunnel（`ai.seatunnel.home`）缺少 `connector-cdc-mysql` / `connector-cdc-postgres` jar，或 `plugin-mapping.properties` 缺少对应映射；worker 上同样需要 |
| 用了 `ai.seatunnel.metadata-path` 后 AI 说没有 MySQL-CDC | 该文件是自己导出的连接器目录，不含 CDC。用 `tools/seatunnel-metadata-exporter/export.sh <SEATUNNEL_HOME> <文件>` 在有 CDC jar 的 SeaTunnel 上重新导出 |
| CDC 作业的时间字段差了几个小时 | MySQL-CDC 按 `server-time-zone` 读取时间，平台默认写 `Asia/Shanghai`。数据库不是上海时间时，在 `application.yaml` 中设置 `ai.seatunnel.cdc-server-time-zone` |
| CDC 选“只全量”生成的是 Jdbc 作业 | SeaTunnel 2.3.13 的 CDC 读完快照后，要等到新的 binlog 事件才会结束，表没有变更时作业不会停止，所以“只全量”用 Jdbc 批量读取，读完自动结束 |
| SeaTunnel Zeta 主 master 切换后，集群里作业仍在运行，DS 任务却显示失败 | DS 原来只看 `seatunnel.sh` 客户端的退出码，客户端在 master 切换时可能收到失败结果、或连接超时后退出。现在客户端异常退出后，worker 通过集群的 REST 接口（各节点 `seatunnel.yaml` 的 `http.enable-http`，默认端口 8080）查询作业：作业仍在运行就由 DS 接管，任务日志先写一段“已由 DolphinScheduler 接管”（含客户端退出的原因），之后按 `print-job-metrics-info-interval`（默认 60s）继续输出与客户端格式相同的 `Job Progress Information（由 DolphinScheduler 跟踪）`，作业结束时输出 `Job Statistic Information`，失败时写出集群返回的错误。DS 任务在这期间保持运行中；在 DS 中停止任务会调用 `/stop-job` 停止集群作业。只对 Zeta 引擎的 cluster 模式生效 |
| 任务日志提示“通过 REST 查询 … 失败，改用 seatunnel.sh” | worker 访问不到集群的 REST 接口时，改用 `seatunnel.sh -j / -l / -can`（以登录 shell 执行），只能输出状态、不能输出读写条数，日志中会写出失败原因。REST 地址默认取 worker 上 `$SEATUNNEL_HOME/config/hazelcast-client.yaml` 中各节点的主机，加上 `seatunnel.yaml` 的 `http.port`；开启了 `enable-basic-auth` 时自动使用其中的用户名和密码。地址不对时，在 DS 环境配置中指定：`export SEATUNNEL_REST_URLS=http://node01:8080,http://node02:8080,http://node03:8080`。worker 需要能访问这些端口。同一台机器上同时运行 master 和 worker 时，只有先启动的那个占到 8080，另一个可以改用其他端口并写进 `SEATUNNEL_REST_URLS` |
| 运行 SeaTunnel 任务时提示“集群中已有同名作业 … 为避免重复运行，本次不提交” | 提交前 worker 通过 REST（不可用时用 `seatunnel.sh -l`）检查集群中有没有同名、未结束的作业，避免同一作业运行两份。作业名优先取“其他参数”中的 `-n`，其次是配置 `env` 中的 `job.name`，都没有时 DS 自动加上 `-n '<任务名>'`。确认原作业应该停止时，在 DS 中停止原任务实例，或在集群执行提示中的 `seatunnel.sh -can <job id>`，再重新运行。不同任务请使用不同的作业名。集群查询失败时只记录警告，照常提交。不建议把集群的 `job-schedule-strategy` 改成 `WAIT`，否则 slot 不足时重复的作业会一直排队 |
| SeaTunnel 任务日志提示“实时跟踪已暂停：获取日志失败” | 实时跟踪通过 api-server 读取 worker 上的日志（`/log/tail`），读取失败（例如 worker 重启中）时停止轮询，避免反复报错。点“刷新”重新开始跟踪，或点“完整日志”。第一次打开时会读取整个日志文件再取末尾：流作业的日志已被压缩到 3MB 以内，很快；升级前产生、未压缩的大日志，耗时与“下载日志”相同。日志被压缩后，跟踪会自动重新取末尾 |
| Kafka 消费延迟页面的 lag 怎么算、为什么显示“未提交”或“无法确定” | lag = 各分区最新 offset − 消费者组已提交的 offset，由 api-server 用 Kafka AdminClient 读取，只读位点、不加入消费者组，对作业没有影响；结果缓存 30s。SeaTunnel 在 checkpoint 时提交位点，所以 lag 会随 checkpoint 间隔波动。消费者组取任务配置中的 `consumer.group`，没写时为 SeaTunnel 默认的 `SeaTunnel-Consumer-Group`（多个任务共用时页面会提示，位点会互相影响，建议每个任务使用自己的组）。“未提交”：该组还没有提交过位点（作业没运行过，或还没完成第一次 checkpoint）。“无法确定”：组名、topic 或地址使用了 `${参数}`，或配置了 `commit_on_checkpoint = false`，或地址不是已登记的 SeaTunnel 连接、且需要认证（请在安全中心登记该 Kafka 连接）。api-server 需要能访问 Kafka，连接的账号需要读取该消费者组位点的权限（group 的 DESCRIBE） |
| 监控中心的 SeaTunnel 页面显示“未配置 SeaTunnel 集群”或“无法访问 SeaTunnel 集群” | 页面由 api-server 调用 SeaTunnel 各节点的 REST 接口（`seatunnel.yaml` 的 `http.enable-http`，默认 8080）获取数据，任一节点答复即可，结果缓存 10s。地址默认取 `ai.seatunnel.home` 下 `config/hazelcast-client.yaml` 中各节点的主机加 `seatunnel.yaml` 的 `http.port`；也可以在 `application.yaml` 中直接指定 `ai.seatunnel.rest-urls: http://node01:8080,http://node02:8080,http://node03:8080`，修改后重启 api-server。api-server 需要能访问这些端口；无法访问时页面会列出每个地址的失败原因。节点角色（Master / Worker）按 `hazelcast-master.yaml`、`hazelcast-worker.yaml` 中的端口推断，active master 以集群返回的为准；在 `hazelcast-client.yaml` 中配置了、但不在集群中的节点显示为“离线” |
| 流作业的任务日志中有一行“[DolphinScheduler] 已省略 N 行日志（… ~ …）” | 流作业（`job.mode = "STREAMING"`）一直运行，客户端每分钟输出一次进度，日志会越来越大；DS 页面查看日志时逐行渲染，文件太大会打不开。worker 每 5 分钟检查一次，超过 3MB（约 3.5 万行）时只保留开头 256KB（启动命令、配置、job id）和最近 1.5MB（约最近 20 小时），中间换成这一行说明，日志输出频率和内容不变。压缩时会短暂暂停该任务的日志写入，不会丢行。可在 DS 环境配置中调整（单位 KB）：`SEATUNNEL_TASK_LOG_MAX_KB`（默认 3072，0 表示不压缩）、`SEATUNNEL_TASK_LOG_HEAD_KB`（默认 256）、`SEATUNNEL_TASK_LOG_TAIL_KB`（默认 1536），不建议上限超过 5MB |
| 勾选“同步表结构变更”后，生成的配置去掉了 Sql 等转换 | SeaTunnel 2.3.13 只有 MySQL-CDC 支持同步 DDL（新增、修改、删除、重命名字段），并且来源必须直接写入 Jdbc 的 MySQL / PostgreSQL 目标；中间有转换时，作业会在第一个 DDL 时失败，之后的数据丢失。需要改名或类型转换时，不能同时开启这个选项 |
| PostgreSQL 磁盘被 WAL 占满 | 每个 Postgres-CDC 任务有自己的复制槽 `ds_seatunnel_<任务code>`，作业停止后复制槽仍保留，PostgreSQL 会为它保留 WAL。任务下线不再使用时，执行 `SELECT pg_drop_replication_slot('ds_seatunnel_<任务code>')` 删除；用 `SELECT slot_name, active FROM pg_replication_slots` 查看 |
| 选择 CDC 后提示“账号缺少权限”“binlog_format 不是 ROW”等 | 数据库不满足 CDC 条件，把鼠标移到红色标签上可以看到需要执行的语句，由 DBA 处理后重新选择一次连接即可重新检查 |
| AI 生成的作业 url 比连接里多了几个 JDBC 参数 | 调优规则在用户参数后补齐推荐参数：MySQL 读取 `useCursorFetch=true`、`zeroDateTimeBehavior=convertToNull`，MySQL 写入 `rewriteBatchedStatements=true`，PostgreSQL 写入 `reWriteBatchedInserts=true`，读取时设置 `fetch_size = 10000`。连接里写了的同名参数优先，例如不希望零日期读成 NULL 时，在“JDBC 参数”中写 `zeroDateTimeBehavior=EXCEPTION`；时区、SSL 只使用连接里的值 |
| AI 生成的配置并行度太高或太低 | 调优规则按 topic 分区数和表的估计行数设置并行度，最大值是 `ai.tuning.max-parallelism`（默认 8），按 SeaTunnel 集群规模修改；关闭调优：`ai.tuning.enabled: false` |
| 发消息报 `not authorized to perform: bedrock:...` | 按第五节加 IAM 权限，不需要重启 |
| AI 调用接口报 `the request contains a credential … is neither an address the user wrote` | 请求带了 token 或密码，但目标地址不是用户在对话中写过的，也不是选中的连接。凭证只发往这些地址：在消息里写出完整地址，或在安全中心登记该接口。不带凭证的公共接口可以直接调用 |
| 希望 AI 只能调用用户写过的地址 | 在 `application.yaml` 的 `ai.http-sample` 下设置 `only-user-hosts: true`；要禁止访问内网，可在 `denied-hosts` 中加入网段，例如 `10.0.0.0/8` |
| Databricks 测试连接报 `The Databricks JDBC driver is not configured` | 未设置 `ai.connection.databricks-driver`，或路径不对，改好后重启 api-server |
| Databricks 测试连接报 `No answer from Databricks within 50s` | SQL warehouse 处于停止状态，正在启动，稍后重试；或 api-server 访问不到 workspace 的 443 端口 |
| 同步链路刷新报 `the class com.mysql.cj.jdbc.Driver is not found` | api-server 的 libs 中没有 MySQL JDBC 驱动，把 `mysql-connector-j` 放到 `api-server/libs` 后重启 |
| 同步链路刷新报 `Public Key Retrieval is not allowed` | MySQL 8 的认证方式要求，在对应连接的“JDBC 参数”中填写 `allowPublicKeyRetrieval=true&useSSL=false`（或启用 SSL） |
| 同步链路中显示“正则未展开”，原因是 `password is a parameter` | 任务没有使用已注册的连接，密码是任务参数，无法连接。在安全中心 → SeaTunnel配置 中注册该地址的连接后再刷新 |
| 同步链路中显示“沿用上次结果” | 这次刷新连不上该数据源或没有列出权限，显示的是上次刷新的结果，原因见“刷新时间”列的提示 |
| WebSocket 作业报 `Plugin ... pluginName='WebSocket' not found` | 运行作业的 worker 上 SeaTunnel 的 `plugin-mapping.properties` 缺少 `seatunnel.source.WebSocket = connector-websocket`，或没有放入 connector jar |
| WebSocket 测试连接报 `rejected with HTTP 451` | 服务端拒绝 api-server 所在地区，例如币安拒绝美国 IP，改用 `data-stream.binance.vision` 或 `stream.binance.us` |
| WebSocket 取样提示 `no message received` | 订阅消息不正确，或该订阅在取样的等待时间（`ai.connection.timeout`，默认 10 秒）内没有推送数据 |
| 启动报 AWS SDK 相关的 `NoSuchMethodError` | libs 中残留了旧版 AWS SDK jar，执行回滚后重新安装 |

## 九、历史任务实例清理（可选，手动执行）

DolphinScheduler 不会自动清理实例数据。`t_ds_task_instance` 每个任务每次运行写一行，定时任务多时增长最快；首页的任务统计和任务实例页面按 `project_code + start_time` 查询，而原表没有这个索引，数据越多越慢。

`cleanup_task_instances_mysql.sql` 只删除 **60 天前、已结束的工作流里已结束的任务实例**（`t_ds_task_instance`、`t_ds_task_instance_context`，以及 `t_ds_task_group_queue` 中对应的排队记录）：

| 不删除 | 说明 |
|---|---|
| 工作流定义、工作流实例、子工作流关系 | 60 天前的工作流实例仍在列表中，状态、耗时都在 |
| 运行中、暂停、等待中的工作流和它们的任务 | 暂停的工作流可以恢复，需要任务实例 |
| 告警、审计日志、命令表、日志文件 | 日志有自己的保留策略 |

**删除后的影响**：打开 60 天前的工作流实例详情，DAG 上看不到各任务的运行状态，也不能再"从失败节点恢复"。

**执行步骤**：
1. 备份 `t_ds_task_instance`、`t_ds_task_instance_context`，例如 `mysqldump --single-transaction <库名> t_ds_task_instance t_ds_task_instance_context > task_instance_backup.sql`；
2. 业务低峰期，在 MySQL 客户端中按文件顺序执行：第 0 步预估要删除的行数；第 1 步设置截止时间、建暂存表；第 2 步的 5 条语句为一轮，重复执行，直到第一条 INSERT 影响 0 行；第 3 步收尾；
3. 每轮删 10000 条任务实例，可以随时中断，之后从第 1 步重新开始；
4. 首次执行时历史数据多，可能需要较长时间；之后建议每月执行一次。

**可选索引**：文件最后的 `ALTER TABLE t_ds_task_instance ADD INDEX idx_project_start (project_code, start_time)` 对应首页统计的查询，MySQL 5.7 / 8.0 在线添加不锁表，只需执行一次。

