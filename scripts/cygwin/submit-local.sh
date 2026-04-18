#!/usr/bin/env bash

# -----------------------------------------------------------------------------
# 本地 Flink 部署模式提交流程脚本
#
# 适用场景：
# - Flink 1.20.3 已经部署在当前机器
# - 通过 Cygwin64 终端执行脚本
# - 需要把当前项目打包后的 Jar 提交到本机 Flink standalone 集群
#
# 典型用法：
#   bash scripts/cygwin/submit-local.sh scripts/cygwin/flink-local.env
#
# 可选能力：
# - 如果本地集群尚未启动，可配置 AUTO_START_LOCAL_CLUSTER=true 自动尝试启动
# - 支持 restore savepoint
# - 支持 preview-plan 预览子命令模式
# -----------------------------------------------------------------------------

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck disable=SC1091
source "${SCRIPT_DIR}/common.sh"

ENV_FILE="${1:-${SCRIPT_DIR}/flink-local.env}"
COMMAND_MODE="${2:-run}"

load_env_file "$ENV_FILE"
apply_default_envs

: "${LOCAL_FLINK_HOME:=}"
: "${AUTO_START_LOCAL_CLUSTER:=false}"
: "${LOCAL_JOBMANAGER:=localhost:8083}"

validate_base_envs
[[ -n "$LOCAL_FLINK_HOME" ]] || fail "本地模式必须配置 LOCAL_FLINK_HOME。"

LOCAL_FLINK_HOME="$(normalize_path "$LOCAL_FLINK_HOME")"
JOB_JAR="$(normalize_path "$JOB_JAR")"
FLINK_CONFIG_FILE="$(normalize_path "$FLINK_CONFIG_FILE")"
SAVEPOINT_PATH="$(normalize_path "$SAVEPOINT_PATH")"
PREVIEW_OUTPUT="$(normalize_path "$PREVIEW_OUTPUT")"

require_dir "$LOCAL_FLINK_HOME"

FLINK_BIN="${LOCAL_FLINK_HOME}/bin/flink"
START_CLUSTER_BIN="${LOCAL_FLINK_HOME}/bin/start-cluster.sh"
require_flink_cli "$FLINK_BIN"

# 如果用户希望自动拉起本地 standalone 集群，则先尝试启动。
if [[ "$AUTO_START_LOCAL_CLUSTER" == "true" ]]; then
  if [[ -f "$START_CLUSTER_BIN" ]]; then
    log_info "检测到启用自动启动本地集群，开始执行 start-cluster.sh"
    run_command "$START_CLUSTER_BIN"
  else
    log_warn "未找到 start-cluster.sh，跳过自动启动：$START_CLUSTER_BIN"
  fi
fi

read_array_from_function_output RUN_MODE_ARGS build_run_mode_args
read_array_from_function_output RESTORE_ARGS build_restore_args
read_array_from_function_output PROGRAM_ARGS build_program_args "$COMMAND_MODE"

FLINK_CMD=(
  "$FLINK_BIN"
  run
  "${RUN_MODE_ARGS[@]}"
  -m "$LOCAL_JOBMANAGER"
  "${RESTORE_ARGS[@]}"
  -c "$FLINK_MAIN_CLASS"
)

if [[ -n "$EXTRA_FLINK_ARGS" ]]; then
  # shellcheck disable=SC2206
  EXTRA_FLINK_ARGS_ARR=( $EXTRA_FLINK_ARGS )
  FLINK_CMD+=("${EXTRA_FLINK_ARGS_ARR[@]}")
fi

FLINK_CMD+=("$JOB_JAR")
FLINK_CMD+=("${PROGRAM_ARGS[@]}")

log_info "开始提交本地 Flink 作业"
run_command "${FLINK_CMD[@]}"
