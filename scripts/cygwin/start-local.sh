#!/usr/bin/env bash

# -----------------------------------------------------------------------------
# 本地 Flink 运维脚本：启动本地 standalone 集群
#
# 用法：
#   bash scripts/cygwin/start-local.sh scripts/cygwin/flink-local.env
# -----------------------------------------------------------------------------

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck disable=SC1091
source "${SCRIPT_DIR}/common.sh"

ENV_FILE="${1:-${SCRIPT_DIR}/flink-local.env}"

load_env_file "$ENV_FILE"
apply_default_envs

: "${LOCAL_FLINK_HOME:=}"
: "${LOCAL_JOBMANAGER:=localhost:8081}"

validate_local_flink_home
set_local_flink_bins

if [[ -f "$START_CLUSTER_BIN" ]]; then
  log_info "开始启动本地 Flink standalone 集群"
  run_command "$START_CLUSTER_BIN"
else
  fail "未找到启动脚本：$START_CLUSTER_BIN"
fi

sleep 2
if check_jobmanager_rest "$LOCAL_JOBMANAGER"; then
  log_info "本地 Flink 集群已启动，JobManager 可访问：$LOCAL_JOBMANAGER"
else
  log_warn "启动命令已执行，但暂未确认 JobManager REST 可访问：$LOCAL_JOBMANAGER"
fi
