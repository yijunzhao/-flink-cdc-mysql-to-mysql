#!/usr/bin/env bash

# -----------------------------------------------------------------------------
# Cygwin 场景下的 Flink 作业提交公共函数库
#
# 设计目标：
# 1. 统一本地部署 / 远程集群两类提交流程的公共逻辑
# 2. 统一处理路径、参数、校验、日志打印
# 3. 尽量降低 Windows + Cygwin + Flink 混合环境下的使用成本
#
# 使用方式：
# - 被 submit-local.sh / submit-remote.sh source 引用
# - 也可以在未来继续复用到 savepoint / cancel / preview 等脚本中
# -----------------------------------------------------------------------------

set -o pipefail

# 输出信息日志，便于区分脚本阶段。
log_info() {
  echo "[INFO] $*"
}

# 输出警告日志。
log_warn() {
  echo "[WARN] $*" >&2
}

# 输出错误日志并退出。
fail() {
  echo "[ERROR] $*" >&2
  exit 1
}

# 判断当前脚本是否运行在 Cygwin 环境中。
is_cygwin() {
  [[ "$(uname -s)" == CYGWIN* ]]
}

# 将路径转成适合当前 shell 的风格。
#
# 说明：
# - 在 Cygwin 下，Flink Shell 脚本通常可以直接接受 Unix 风格路径
# - 如果后续需要传给 Windows 原生命令，可以再补充 Windows 路径转换逻辑
normalize_path() {
  local raw_path="$1"
  if [[ -z "$raw_path" ]]; then
    echo ""
    return 0
  fi
  if is_cygwin; then
    cygpath -u "$raw_path" 2>/dev/null || echo "$raw_path"
  else
    echo "$raw_path"
  fi
}

# 判断是否是文件。
require_file() {
  local path="$1"
  [[ -f "$path" ]] || fail "文件不存在：$path"
}

# 判断是否是目录。
require_dir() {
  local path="$1"
  [[ -d "$path" ]] || fail "目录不存在：$path"
}

# 加载环境配置文件。
#
# 说明：
# - 配置文件格式为普通 shell 变量定义
# - 允许脚本调用者通过第一个参数显式指定 env 文件
load_env_file() {
  local env_file="$1"
  [[ -n "$env_file" ]] || fail "未指定环境配置文件。"
  require_file "$env_file"

  log_info "加载环境配置：$env_file"
  # shellcheck disable=SC1090
  source "$env_file"
}

# 给变量设置默认值，避免每个脚本重复写。
apply_default_envs() {
  : "${CYGWIN_HOME:=/cygdrive/c/cygwin64}"
  : "${FLINK_MAIN_CLASS:=com.rongzer.flink.job.MysqlToMysqlCdcJob}"
  : "${JOB_JAR:=target/FlinkPureJob-1.0-SNAPSHOT.jar}"
  : "${FLINK_CONFIG_FILE:=}"
  : "${FLINK_RUN_MODE:=detached}"
  : "${SAVEPOINT_PATH:=}"
  : "${ALLOW_NON_RESTORED_STATE:=false}"
  : "${PREVIEW_ONLY:=false}"
  : "${PREVIEW_STDOUT_FORMAT:=}"
  : "${PREVIEW_EXPORT_FORMATS:=}"
  : "${PREVIEW_OUTPUT:=}"
  : "${EXTRA_PROGRAM_ARGS:=}"
  : "${EXTRA_FLINK_ARGS:=}"
}

# 基础变量校验。
validate_base_envs() {
  require_dir "$CYGWIN_HOME"
  require_file "$JOB_JAR"
  [[ -n "$FLINK_CONFIG_FILE" ]] || fail "必须配置 FLINK_CONFIG_FILE。"
  require_file "$FLINK_CONFIG_FILE"
}

# 组装与业务主类相关的参数。
#
# 说明：
# - 正常同步场景至少要传 --config
# - 如果脚本侧希望只做预览，可以附加 preview-plan 子命令
build_program_args() {
  local command_mode="${1:-run}"
  local -a args=()

  if [[ "$command_mode" == "preview" ]]; then
    args+=("preview-plan")
    if [[ -n "$PREVIEW_STDOUT_FORMAT" ]]; then
      args+=("--stdout-format=${PREVIEW_STDOUT_FORMAT}")
    fi
    if [[ -n "$PREVIEW_EXPORT_FORMATS" ]]; then
      args+=("--export-formats=${PREVIEW_EXPORT_FORMATS}")
    fi
    if [[ -n "$PREVIEW_OUTPUT" ]]; then
      args+=("--output=${PREVIEW_OUTPUT}")
    fi
  fi

  args+=("--config=${FLINK_CONFIG_FILE}")

  if [[ -n "$EXTRA_PROGRAM_ARGS" ]]; then
    # shellcheck disable=SC2206
    local extra_program_args=( $EXTRA_PROGRAM_ARGS )
    args+=("${extra_program_args[@]}")
  fi

  printf '%s\n' "${args[@]}"
}

# 根据 savepoint 配置生成 Flink CLI 参数。
build_restore_args() {
  local -a args=()
  if [[ -n "$SAVEPOINT_PATH" ]]; then
    args+=("-s" "$SAVEPOINT_PATH")
    if [[ "$ALLOW_NON_RESTORED_STATE" == "true" ]]; then
      args+=("-n")
    fi
  fi
  printf '%s\n' "${args[@]}"
}

# 组装 detached / attached 运行参数。
build_run_mode_args() {
  local -a args=()
  if [[ "$FLINK_RUN_MODE" == "detached" ]]; then
    args+=("-d")
  fi
  printf '%s\n' "${args[@]}"
}

# 输出最终命令，便于排障。
print_command() {
  log_info "最终执行命令："
  printf '  %q' "$@"
  printf '\n'
}

# 执行命令。
run_command() {
  print_command "$@"
  "$@"
}

# 检查 Flink CLI 是否存在。
require_flink_cli() {
  local flink_bin="$1"
  require_file "$flink_bin"
  [[ -x "$flink_bin" ]] || log_warn "Flink CLI 可能没有执行权限：$flink_bin"
}

# 把多行输出读成数组。
read_array_from_function_output() {
  local __result_var="$1"
  shift
  local -a values=()
  while IFS= read -r line; do
    [[ -n "$line" ]] && values+=("$line")
  done < <("$@")
  eval "$__result_var"='("${values[@]}")'
}

# 本地 Flink 安装路径通用校验。
validate_local_flink_home() {
  [[ -n "${LOCAL_FLINK_HOME:-}" ]] || fail "必须配置 LOCAL_FLINK_HOME。"
  LOCAL_FLINK_HOME="$(normalize_path "$LOCAL_FLINK_HOME")"
  require_dir "$LOCAL_FLINK_HOME"
}

# 获取本地 Flink 相关脚本路径。
set_local_flink_bins() {
  FLINK_BIN="${LOCAL_FLINK_HOME}/bin/flink"
  START_CLUSTER_BIN="${LOCAL_FLINK_HOME}/bin/start-cluster.sh"
  STOP_CLUSTER_BIN="${LOCAL_FLINK_HOME}/bin/stop-cluster.sh"
  JOBMANAGER_START_BIN="${LOCAL_FLINK_HOME}/bin/jobmanager.sh"
  TASKMANAGER_START_BIN="${LOCAL_FLINK_HOME}/bin/taskmanager.sh"
  require_flink_cli "$FLINK_BIN"
}

# 通过 curl 判断 JobManager REST 是否可达。
check_jobmanager_rest() {
  local jobmanager_addr="$1"
  local url="http://${jobmanager_addr}/overview"
  if command -v curl >/dev/null 2>&1; then
    curl --silent --show-error --max-time 5 "$url" >/dev/null 2>&1
    return $?
  fi
  log_warn "当前环境未安装 curl，无法校验 JobManager REST 状态：$url"
  return 2
}
