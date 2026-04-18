#!/usr/bin/env bash

# -----------------------------------------------------------------------------
# 本地 Flink 运维脚本：停止本地 standalone 集群
#
# 用法：
#   bash scripts/cygwin/stop-local.sh scripts/cygwin/flink-local.env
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

if [[ -f "$STOP_CLUSTER_BIN" ]]; then
  log_info "开始停止本地 Flink standalone 集群"
  run_command "$STOP_CLUSTER_BIN"
else
  fail "未找到停止脚本：$STOP_CLUSTER_BIN"
fi

sleep 2
if check_jobmanager_rest "$LOCAL_JOBMANAGER"; then
  log_warn "停止命令已执行，但 JobManager 仍可访问：$LOCAL_JOBMANAGER"
else
  log_info "本地 Flink 集群已停止或 JobManager 已不可访问：$LOCAL_JOBMANAGER"
fi
