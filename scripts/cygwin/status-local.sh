#!/usr/bin/env bash

# -----------------------------------------------------------------------------
# 本地 Flink 运维脚本：查看本地 standalone 集群状态
#
# 用法：
#   bash scripts/cygwin/status-local.sh scripts/cygwin/flink-local.env
#
# 输出内容：
# - JobManager REST 连通性
# - Flink 当前作业列表（若可访问）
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

log_info "检查本地 JobManager 状态：$LOCAL_JOBMANAGER"
if check_jobmanager_rest "$LOCAL_JOBMANAGER"; then
  log_info "JobManager REST 可访问"
else
  fail "JobManager REST 不可访问：$LOCAL_JOBMANAGER"
fi

log_info "尝试获取本地 Flink 作业列表"
run_command "$FLINK_BIN" list -m "$LOCAL_JOBMANAGER"
