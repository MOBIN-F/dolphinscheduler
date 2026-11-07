#!/bin/bash
#
# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements.  See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License.  You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#

# Builds the deployment package target/ds-ai-deploy and target/ds-ai-deploy-3.4.2.tar.gz from the built artifacts.
# Build the modules (and dolphinscheduler-ui/dist) first, see "Fork: SeaTunnel AI 部署包" of CLAUDE.md.
# This script runs on the build machine only, it is not part of the package.
#
# DS_AI_BUILD_HOME (default ~/.ds-ai-build): its api-server-libs/ has the third-party jars of the AI module that the
# api server does not have yet
set -euo pipefail

ROOT=$(cd "$(dirname "$0")/../../.."; pwd)
BUILD_HOME="${DS_AI_BUILD_HOME:-$HOME/.ds-ai-build}"
cd "$ROOT"
ls "$BUILD_HOME/api-server-libs"/*.jar >/dev/null 2>&1 || { echo "$BUILD_HOME/api-server-libs/*.jar not found" >&2; exit 1; }
[ -f dolphinscheduler-ui/dist/index.html ] || { echo "dolphinscheduler-ui/dist not found, build the ui first" >&2; exit 1; }

OUT=target/ds-ai-deploy
rm -rf "$OUT" target/ds-ai-deploy-3.4.2.tar.gz
mkdir -p "$OUT"/{api-server-libs,master-server-libs,worker-server-libs,alert-server-libs,task-plugins,alert-plugins,ui}
cp "$BUILD_HOME/api-server-libs"/*.jar "$OUT/api-server-libs/"
for m in ai api dao; do cp dolphinscheduler-$m/target/dolphinscheduler-$m-3.4.2.jar "$OUT/api-server-libs/"; done
for m in master dao task-executor; do cp dolphinscheduler-$m/target/dolphinscheduler-$m-3.4.2.jar "$OUT/master-server-libs/"; done
# The RPC contract to master: "restore from savepoint" of a rerun, api and master use the same one
for d in api-server-libs master-server-libs; do
  cp dolphinscheduler-extract/dolphinscheduler-extract-master/target/dolphinscheduler-extract-master-3.4.2.jar "$OUT/$d/"
done
for m in worker task-executor; do cp dolphinscheduler-$m/target/dolphinscheduler-$m-3.4.2.jar "$OUT/worker-server-libs/"; done
# The task plugin replaces the one in plugins/task-plugins of DolphinScheduler, the shade jar like the release
cp dolphinscheduler-task-plugin/dolphinscheduler-task-seatunnel/target/dolphinscheduler-task-seatunnel-3.4.2-shade.jar "$OUT/task-plugins/"
# The alert server adds the failed tasks to the workflow alerts, the Feishu plugin sends them as a card
cp dolphinscheduler-alert/dolphinscheduler-alert-server/target/dolphinscheduler-alert-server-3.4.2.jar "$OUT/alert-server-libs/"
cp dolphinscheduler-alert/dolphinscheduler-alert-plugins/dolphinscheduler-alert-feishu/target/dolphinscheduler-alert-feishu-3.4.2-shade.jar "$OUT/alert-plugins/"
cp -R dolphinscheduler-ai/tools/seatunnel-metadata-exporter "$OUT/"
D=dolphinscheduler-ai/tools/deploy
cp $D/{install.sh,rollback.sh,DEPLOY.md,application-ai.yaml,remove-from-api-server-libs.txt} "$OUT/"
cp $D/*.sql "$OUT/"
chmod +x "$OUT/install.sh" "$OUT/rollback.sh"
COPYFILE_DISABLE=1 tar --no-xattrs --no-mac-metadata -czf "$OUT/ui/dolphinscheduler-ui-3.4.2-ai.tar.gz" -C dolphinscheduler-ui/dist .
(cd "$OUT" && find . -type f ! -name SHA256SUMS | sort | xargs shasum -a 256 > SHA256SUMS)
(cd target && COPYFILE_DISABLE=1 tar --no-xattrs -czf ds-ai-deploy-3.4.2.tar.gz ds-ai-deploy)
echo "Built $ROOT/target/ds-ai-deploy-3.4.2.tar.gz"
(cd target && shasum -a 256 ds-ai-deploy-3.4.2.tar.gz && (md5 -q ds-ai-deploy-3.4.2.tar.gz 2>/dev/null || md5sum ds-ai-deploy-3.4.2.tar.gz))
