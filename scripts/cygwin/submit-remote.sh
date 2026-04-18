#!/usr/bin/env bash

# -----------------------------------------------------------------------------
# 远程 Flink 集群模式提交流程脚本
#
# 适用场景：
# - 当前机器装有 Cygwin64，仅作为提交客户端
# - Flink 集群部署在远程服务器
# - 通过 Flink CLI 的 -m host:port 方式把任务提交到远端集群
#
# 典型用法：
#   bash scripts/cygwin/submit-remote.sh scripts/cygwin/flink-remote.env
#
# 说明：
# - 该脚本不负责远程启动 Flink 集群
# - 该脚本负责“客户端提交”
# - 如果需要上线前核对，可把第二个参数设为 preview
# -----------------------------------------------------------------------------

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck disable=SC1091
source "${SCRIPT_DIR}/common.sh"

ENV_FILE="${1:-${SCRIPT_DIR}/flink-remote.env}"
COMMAND_MODE="${2:-run}"

load_env_file "$ENV_FILE"
apply_default_envs

: "${REMOTE_FLINK_BIN:=}"
: "${REMOTE_JOBMANAGER:=}"

validate_base_envs
[[ -n "$REMOTE_FLINK_BIN" ]] || fail "远程模式必须配置 REMOTE_FLINK_BIN。"
[[ -n "$REMOTE_JOBMANAGER" ]] || fail "远程模式必须配置 REMOTE_JOBMANAGER，例如 192.168.10.21:8081。"

REMOTE_FLINK_BIN="$(normalize_path "$REMOTE_FLINK_BIN")"
JOB_JAR="$(normalize_path "$JOB_JAR")"
FLINK_CONFIG_FILE="$(normalize_path "$FLINK_CONFIG_FILE")"
SAVEPOINT_PATH="$(normalize_path "$SAVEPOINT_PATH")"
PREVIEW_OUTPUT="$(normalize_path "$PREVIEW_OUTPUT")"

require_flink_cli "$REMOTE_FLINK_BIN"

read_array_from_function_output RUN_MODE_ARGS build_run_mode_args
read_array_from_function_output RESTORE_ARGS build_restore_args
read_array_from_function_output PROGRAM_ARGS build_program_args "$COMMAND_MODE"

FLINK_CMD=(
  "$REMOTE_FLINK_BIN"
  run
  "${RUN_MODE_ARGS[@]}"
  -m "$REMOTE_JOBMANAGER"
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

log_info "开始提交远程 Flink 作业"
run_command "${FLINK_CMD[@]}"
