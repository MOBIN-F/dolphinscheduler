# AGENT.md - Apache DolphinScheduler

Apache DolphinScheduler is a distributed, visual DAG workflow-scheduling platform. This is the monorepo: backend servers (master / worker / api / alert), a Vue 3 frontend, plugin families for tasks / datasources / storage / alerting / scheduling, and the release tooling.

**This file is an agent-facing project index, adapted from `CLAUDE.md`.** Module-specific details currently live in each module's `CLAUDE.md`; use those files as the source of truth and do not duplicate module contents here.

---

## Tech stack (project-wide)

- **Java 1.8** (do not assume 11+ APIs; `dolphinscheduler-api-test` is the only Java 11 island).
- **Spring Boot 2.6.1** across servers, **Jetty** (Tomcat is excluded transitively).
- **MyBatis-Plus** for ORM; **HikariCP** for the metadata DB pool, **Druid** inside user-facing datasource plugins.
- **Quartz** for cron scheduling (via `scheduler-plugin`).
- **Netty / gRPC** for inter-server RPC (see `extract-base`).
- **Vue 3 + Vite + TypeScript + Naive UI** for the frontend.
- **Maven** multi-module reactor (26 modules in root `pom.xml` + 2 test modules).
- **Zookeeper 3.8** by default for the registry (Etcd and JDBC also supported).

## Runnable services

A production deployment runs **four independent services** (plus an external registry and metadata DB). A fifth entry point, `StandaloneServer`, embeds all four in one JVM for development.

| Service | Module | Main class | Default ports |
|---------|--------|------------|---------------|
| **API** | [`dolphinscheduler-api`](dolphinscheduler-api/CLAUDE.md) | `org.apache.dolphinscheduler.api.ApiApplicationServer` | `12345` (HTTP / UI + REST) |
| **Master** | [`dolphinscheduler-master`](dolphinscheduler-master/CLAUDE.md) | `org.apache.dolphinscheduler.server.master.MasterServer` | `5679` (RPC) |
| **Worker** | [`dolphinscheduler-worker`](dolphinscheduler-worker/CLAUDE.md) | `org.apache.dolphinscheduler.server.worker.WorkerServer` | `1235` (RPC) |
| **Alert** | [`dolphinscheduler-alert`](dolphinscheduler-alert/CLAUDE.md) (to `-alert-server`) | `org.apache.dolphinscheduler.alert.AlertServer` | `50053` (HTTP), `50052` (RPC) |
| Standalone (dev only) | [`dolphinscheduler-standalone-server`](dolphinscheduler-standalone-server/CLAUDE.md) | `org.apache.dolphinscheduler.StandaloneServer` | `12345` + `50052` (API + alert; master/worker use in-JVM calls) |

Every service is a `@SpringBootApplication` on Jetty and implements `IStoppable`. Scale Master / Worker / Alert horizontally; coordination happens via the registry (Zookeeper by default). API is stateless and also scales horizontally behind a load balancer.

Ports are overridable via `server.port` / service-specific keys in each service's `application.yaml`.

## Build & run

```bash
# Full build (release profile; produces dist tarball)
./mvnw clean install -Prelease

# Zookeeper 3.4 legacy
./mvnw clean install -Prelease -Dzk-3.4

# Skip UI build (faster iteration on backend only)
./mvnw -pl '!dolphinscheduler-ui' clean install

# Build one module (+ its required siblings)
./mvnw -pl dolphinscheduler-master -am clean install

# Format (Spotless is configured)
./mvnw spotless:apply

# Standalone server (after building)
cd dolphinscheduler-standalone-server/target && ./bin/start.sh
```

Binary artifact: `dolphinscheduler-dist/target/apache-dolphinscheduler-*-bin.tar.gz`.

## Test

```bash
# Unit tests for one module
./mvnw -pl dolphinscheduler-master test

# API integration tests (separate reactor, requires Docker)
mvn -pl dolphinscheduler-api-test/dolphinscheduler-api-test-case test

# E2E browser tests (Selenium + Docker)
mvn -pl dolphinscheduler-e2e/dolphinscheduler-e2e-case test

# Apple Silicon: add -Dm1_chip=true to the Docker-driven suites
```

---

## Module index

Click into a module's `CLAUDE.md` for details. Each description is one line here on purpose.

### Core execution

- [`dolphinscheduler-master`](dolphinscheduler-master/CLAUDE.md) - workflow orchestration engine; consumes `Command`s, runs the DAG state machine, dispatches to workers.
- [`dolphinscheduler-worker`](dolphinscheduler-worker/CLAUDE.md) - runs physical tasks dispatched from master; hosts task plugins.
- [`dolphinscheduler-task-executor`](dolphinscheduler-task-executor/CLAUDE.md) - reusable task-lifecycle framework embedded by the worker.
- [`dolphinscheduler-alert`](dolphinscheduler-alert/CLAUDE.md) - alert server + channel plugins (email, Feishu, DingTalk, ...).

### API layer

- [`dolphinscheduler-api`](dolphinscheduler-api/CLAUDE.md) - REST API server (entry point for UI, Python SDK, external clients).
- [`dolphinscheduler-api-test`](dolphinscheduler-api-test/CLAUDE.md) - integration tests against the REST API (Docker Compose + Testcontainers).
- [`dolphinscheduler-authentication`](dolphinscheduler-authentication/CLAUDE.md) - Actuator-endpoint auth + AWS credential helpers (NOT the main login path).

### Shared libraries

- [`dolphinscheduler-common`](dolphinscheduler-common/CLAUDE.md) - foundation utilities (everything depends on this).
- [`dolphinscheduler-dao`](dolphinscheduler-dao/CLAUDE.md) - MyBatis DAO layer + SQL migration scripts.
- [`dolphinscheduler-service`](dolphinscheduler-service/CLAUDE.md) - business logic between DAO and the servers.
- [`dolphinscheduler-spi`](dolphinscheduler-spi/CLAUDE.md) - Service-Provider Interface root (every plugin depends on this).
- [`dolphinscheduler-extract`](dolphinscheduler-extract/CLAUDE.md) - RPC interface contracts between servers.
- [`dolphinscheduler-eventbus`](dolphinscheduler-eventbus/CLAUDE.md) - in-process event-bus abstractions.
- [`dolphinscheduler-registry`](dolphinscheduler-registry/CLAUDE.md) - pluggable registry (Zookeeper / Etcd / JDBC).
- [`dolphinscheduler-meter`](dolphinscheduler-meter/CLAUDE.md) - metrics (Prometheus) + server load-protection primitives.

### Plugin families

- [`dolphinscheduler-task-plugin`](dolphinscheduler-task-plugin/CLAUDE.md) - task-type plugins (shell, SQL, Spark, Flink, K8s, EMR, ...). 33 concrete plugins.
- [`dolphinscheduler-datasource-plugin`](dolphinscheduler-datasource-plugin/CLAUDE.md) - user-facing datasource plugins (MySQL, Hive, Trino, Snowflake, ...). 28 concrete plugins.
- [`dolphinscheduler-storage-plugin`](dolphinscheduler-storage-plugin/CLAUDE.md) - resource storage (S3, HDFS, OSS, GCS, ABS, OBS, COS).
- [`dolphinscheduler-scheduler-plugin`](dolphinscheduler-scheduler-plugin/CLAUDE.md) - cron scheduler (Quartz today).
- [`dolphinscheduler-dao-plugin`](dolphinscheduler-dao-plugin/CLAUDE.md) - metadata-DB dialect support (MySQL / PostgreSQL / H2).

### Build, ops, tools

- [`dolphinscheduler-bom`](dolphinscheduler-bom/CLAUDE.md) - Maven BOM; central dependency version pinning.
- [`dolphinscheduler-dist`](dolphinscheduler-dist/CLAUDE.md) - assembles the release tarball + Docker images.
- [`dolphinscheduler-standalone-server`](dolphinscheduler-standalone-server/CLAUDE.md) - all-in-one JVM with H2 (dev / smoke tests).
- [`dolphinscheduler-tools`](dolphinscheduler-tools/CLAUDE.md) - CLIs for schema upgrade + resource / lineage migration.
- [`dolphinscheduler-microbench`](dolphinscheduler-microbench/CLAUDE.md) - JMH micro-benchmarks.
- [`dolphinscheduler-yarn-aop`](dolphinscheduler-yarn-aop/CLAUDE.md) - AspectJ weaver capturing YARN ApplicationIds.

### Frontend & E2E

- [`dolphinscheduler-ui`](dolphinscheduler-ui/CLAUDE.md) - Vue 3 frontend.
- [`dolphinscheduler-e2e`](dolphinscheduler-e2e/CLAUDE.md) - Selenium browser tests.

---

## Architecture overview

A **user** hits the UI, which calls the API server. The API server writes to the **metadata DB** and, for runtime operations (start / kill / pause workflow), talks to the **master** over RPC. The master consumes `t_ds_command` rows, runs the workflow state machine, and dispatches tasks to **workers**. Workers execute task plugins (shell, SQL, Spark, ...) and stream lifecycle events back to master. Failures and SLA breaches flow to the **alert server**, which fans out through alert plugins. **Registry** (Zookeeper / Etcd / JDBC) provides service discovery, leader election, and distributed locks. **Storage plugins** back the resource center and distributed-task artifacts. **Quartz** (via scheduler plugin) fires scheduled workflows, which become new `Command` rows.

## Where things live (quick lookup)

| Looking for... | Start here |
|----------------|------------|
| A REST endpoint | `dolphinscheduler-api/src/main/java/.../api/controller/` |
| Workflow execution logic | `dolphinscheduler-master/src/main/java/.../server/master/engine/` |
| Task execution logic | `dolphinscheduler-worker` + the specific `task-plugin/<type>` |
| How "X" is stored | `dolphinscheduler-dao/src/main/java/.../dao/entity/` |
| SQL schema / upgrade | `dolphinscheduler-dao/src/main/resources/sql/` |
| RPC contract between servers | `dolphinscheduler-extract/dolphinscheduler-extract-<role>` |
| UI page source | `dolphinscheduler-ui/src/views/<feature>/` |
| API call in the UI | `dolphinscheduler-ui/src/service/modules/<resource>.ts` |
| Version of a dependency | `dolphinscheduler-bom/pom.xml` |

## Project-wide conventions

- **Formatting**: Run `./mvnw spotless:apply` before every commit/push. Spotless covers Java sources, `pom.xml`, and Markdown files; CI runs `./mvnw spotless:check` and will fail PRs that are not formatted. Java imports are ordered; license headers are enforced.
- **Commit style**: `[Type-ISSUE_ID][Scope] Subject`, e.g. `[Fix-18168][Worker] ...`. All types except `Chore` require an issue ID. See [commit-message.md](docs/docs/en/contribute/join/commit-message.md) for the full convention.
- **Branching**: `dev` is the main integration branch (not `main`/`master`).
- **PRs must link a GitHub issue** and keep their scope tight: one module / one concern. For `Chore` commits, no issue ID is required by the commit convention.
- **Do not break wire / DB compatibility** silently. Changes to `extract-*` RPC interfaces, `dao` entities, enum values, and `spi.DbType` ripple to deployed clusters mid-upgrade.
- **Only one registry / storage / DB dialect is active at runtime**. Code paths that check "which one" belong inside the plugin SPI, not sprinkled through services.

## Fork: SeaTunnel AI 部署包

本分支（`dev-3.4.2-ai-seatunnel`）在 DolphinScheduler 3.4.2 上增加了 SeaTunnel AI 助手等功能，通过独立的部署包（`target/ds-ai-deploy-3.4.2.tar.gz`）安装到已有集群。打包和安装脚本 `install.sh` / `rollback.sh` 每次都必须遵守下面的规则。

### Agent 硬性约束

- **不允许执行 `git commit` 和 `git push`**（包括 `--amend`、打 tag、强制推送）：只修改工作区，由用户自己提交。
- **代码中不写任何密钥**（API Key、AK/SK、webhook token），测试用占位符或环境变量。
- **部署脚本中不写任何 SQL 操作**：`install.sh` / `rollback.sh` 不连接、不修改数据库。SQL 只放在单独的 `.sql` 文件中，由用户手动执行。
- 未经允许，不向外部服务发送任何内容，例如飞书 webhook。获准后也只发送一次。
- 不删除工作流或线上数据。

### 打包步骤（每次都按这个顺序）

1. 构建改动涉及的模块（离线）：`./mvnw -o install -pl <模块> -DskipTests`。部署包用到的模块有：`dolphinscheduler-ai`、`dolphinscheduler-api`、`dolphinscheduler-dao`、`dolphinscheduler-master`、`dolphinscheduler-task-executor`、`dolphinscheduler-worker`、`dolphinscheduler-task-plugin/dolphinscheduler-task-seatunnel`、`dolphinscheduler-alert/dolphinscheduler-alert-server`、`dolphinscheduler-alert/dolphinscheduler-alert-plugins/dolphinscheduler-alert-feishu`。
2. 有前端改动时构建前端（没有 pnpm）：在 `dolphinscheduler-ui` 目录下执行 `PATH=$PWD/node:$PATH node_modules/.bin/vite build --mode production`。
3. 格式化：执行 `./mvnw spotless:apply`，之后用 `git checkout <module>/pom.xml` 还原被 Spotless 改动的 pom。
4. 打包：执行 `bash dolphinscheduler-ai/tools/deploy/build-pkg.sh`，生成 `target/ds-ai-deploy/` 和 `target/ds-ai-deploy-3.4.2.tar.gz`，其中含 `SHA256SUMS`。AI 模块的第三方 jar 取自 `$DS_AI_BUILD_HOME/api-server-libs/`（默认 `~/.ds-ai-build`）。`build-pkg.sh` 本身不进部署包。
5. 在模拟的 `DS_HOME` 上验证，见下面“安装脚本约束”第 9 条。
6. 告诉用户压缩包的 SHA256 和 MD5，以及需要更新哪些服务、需要手动执行哪些 SQL。

### 部署包目录与安装位置

| 包内目录 | 安装到 | 组件 |
|---|---|---|
| `api-server-libs/`、`ui/`、`application-ai.yaml` | `api-server/libs`、`api-server/ui`、`api-server/conf/application.yaml`（末尾追加 `ai:` 段） | api |
| `master-server-libs/` | `master-server/libs` | master |
| `worker-server-libs/`、`task-plugins/` | `worker-server/libs`、`plugins/task-plugins` | worker |
| `alert-server-libs/`、`alert-plugins/` | `alert-server/libs`、`plugins/alert-plugins` | alert |
| `*.sql` | 不安装，由用户手动执行 | — |

### 安装脚本约束（修改 `install.sh` / `rollback.sh` 时必须保持）

1. **组件**：
   - 支持 `api,master,worker,alert`，不传 `--components` 时自动识别 `DS_HOME` 中已有的服务。
   - 版本检查用 `server_jar`（alert 对应 `dolphinscheduler-alert-server-3.4.2.jar`）。
   - 服务停止检查用 `main_class`，两个脚本中的 `main_class` 必须一致。
2. **先检查，后修改**：
   - 检查项：包完整性（`SHA256SUMS`）、版本、服务已停止、文件可写、jar 版本冲突（`--remove-conflicts`）、api 的 JDK 17、api 与 master 的 `seatunnel.connection.encryption.key` 一致。
   - 有任何错误都退出，什么都不改；`--dry-run` 只检查。
3. **备份**：
   - 每次新建 `ai-backup-<时间>`，不复用已有目录。
   - 记录 `ai-backup-latest`；`ai-backup-original` 只在第一次安装时写入。
   - 旧版本部署包没有改过的目录（例如 `plugins/*`、`alert-server`），要补进 original 备份，保证完全回滚能回到最初的状态。
4. **插件目录只替换本包的插件 jar**：
   - `plugins/task-plugins` 中只替换 `dolphinscheduler-task-seatunnel-*.jar`，`plugins/alert-plugins` 中只替换 `dolphinscheduler-alert-feishu-*.jar`。
   - 备份和恢复的范围也只限这些 jar，不动其他插件。
5. **放错位置的旧插件要移除，并保留在备份中**：
   - `worker-server/libs/dolphinscheduler-task-seatunnel-3.4.2.jar`；
   - `alert-server/libs/dolphinscheduler-alert-feishu-3.4.2.jar`（它在 classpath 中排在前面，会让新插件失效）。
6. **安装后逐个文件 `cmp` 校验**：
   - 任何一步失败，都由 `trap restore ERR` 自动还原，并校验还原结果。
   - 还原不完整时退出码为 2，并给出 `rollback.sh` 命令。
7. **不连接数据库、不执行 SQL**：api 只在 `application.yaml` 末尾追加 `ai:` 段，已经有 `ai:` 段时不改。
8. **改动要同步**：部署包新增一类文件时，`build-pkg.sh`、`install.sh`（检查、备份、安装、校验、还原）、`rollback.sh`、`DEPLOY.md` 必须一起修改。
9. **每次修改脚本后都要验证**：在 `mktemp -d` 创建的模拟 `DS_HOME` 上：
   - 执行 `bash -n`；
   - 执行 `--dry-run`；
   - 安装后执行 `rollback.sh`，用快照（`find … | xargs shasum`）对比，结果必须与安装前完全一致；
   - 涉及多次安装时，还要验证完全回滚能回到第一次安装之前的状态。

## External references

- Release docs (version-specific): https://dolphinscheduler.apache.org/en-us/docs
- GitHub issues: https://github.com/apache/dolphinscheduler/issues
- Python SDK: https://dolphinscheduler.apache.org/python/main/index.html
- Contribution guide: [`docs/docs/en/contribute/join/contribute.md`](docs/docs/en/contribute/join/contribute.md)
