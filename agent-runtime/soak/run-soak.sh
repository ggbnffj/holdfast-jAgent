#!/usr/bin/env bash
# 双实例长稳与故障注入的可复跑入口（ticket 11）。
#
# 用法：bash agent-runtime/soak/run-soak.sh
# 可用环境变量覆盖默认值：
#   HOLDFAST_SOAK_DB=holdfast_11            隔离 MySQL 库名
#   HOLDFAST_SOAK_MYSQL_URL                 完整 JDBC 地址，默认本机 33306 的 HOLDFAST_SOAK_DB
#   HOLDFAST_SOAK_MYSQL_USER=root           数据库用户
#   HOLDFAST_SOAK_MYSQL_PASSWORD=           数据库密码
#   HOLDFAST_SOAK_DURATION=60m              持续时长；短跑只作冒烟，验收不得少于 60m
#   HOLDFAST_SOAK_SEED=20261227             随机种子
#   HOLDFAST_SOAK_RATE=1.0                  每秒提交数
#   HOLDFAST_SOAK_PREFIX=hfs11              隔离表前缀；脚本只清理该前缀下的表
#   HOLDFAST_SOAK_LOG_DIR=<仓库>/target/holdfast-soak  报告、进度、脱敏现场与实例日志目录
#   MVN=mvn                                 Maven 可执行文件；离线环境可设 MVN_ARGS=-o
# 说明：本脚本只连接给定的隔离库与独立表前缀，模型是进程内确定性替身，不访问外部服务。
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
DB="${HOLDFAST_SOAK_DB:-holdfast_11}"
MYSQL_URL="${HOLDFAST_SOAK_MYSQL_URL:-jdbc:mysql://127.0.0.1:33306/${DB}?useSSL=false}"
MYSQL_USER="${HOLDFAST_SOAK_MYSQL_USER:-root}"
MYSQL_PASSWORD="${HOLDFAST_SOAK_MYSQL_PASSWORD:-}"
DURATION="${HOLDFAST_SOAK_DURATION:-60m}"
SEED="${HOLDFAST_SOAK_SEED:-20261227}"
RATE="${HOLDFAST_SOAK_RATE:-1.0}"
PREFIX="${HOLDFAST_SOAK_PREFIX:-hfs11}"
LOG_DIR="${HOLDFAST_SOAK_LOG_DIR:-${ROOT}/target/holdfast-soak}"
MVN="${MVN:-mvn}"
MVN_ARGS="${MVN_ARGS:--o}"

mkdir -p "${LOG_DIR}"
cd "${ROOT}"
# shellcheck disable=SC2086
exec "${MVN}" -B ${MVN_ARGS} \
  "-Dholdfast.test.mysql.url=${MYSQL_URL}" \
  "-Dholdfast.test.mysql.user=${MYSQL_USER}" \
  "-Dholdfast.test.mysql.password=${MYSQL_PASSWORD}" \
  -pl holdfast-store-jdbc -am -Pslow \
  -Dtest=SoakMultiInstanceTest \
  -Dsurefire.failIfNoSpecifiedTests=false \
  "-Dholdfast.soak.duration=${DURATION}" \
  "-Dholdfast.soak.seed=${SEED}" \
  "-Dholdfast.soak.rate=${RATE}" \
  "-Dholdfast.soak.prefix=${PREFIX}" \
  "-Dholdfast.soak.log-dir=${LOG_DIR}" \
  "-Dholdfast.soak.report=${LOG_DIR}/soak-report.json" \
  test
