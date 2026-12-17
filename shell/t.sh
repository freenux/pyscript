#!/usr/bin/env bash
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "${SCRIPT_DIR}/pipeline_lib.sh"

pipeline_init "test_pipeline" "/tmp" 1  # 同时输出到终端和日志文件（默认 0 为仅写日志文件）
run_step "write to log file and std" echo "show me in log file and std"
run_step "step1" echo "hello"
rc=0
try_step "step4" python3 may_fail.py || rc=$?  # 捕获退出码继续执行
log_warn "step4 failed with rc=$rc, step=${PIPELINE_CURRENT_STEP}"
if ! try_step "step5" test -f /tmp/a; then log_warn "step5 failed"; fi
run_step "step2" python3 not_exist.py   # 故意失败，触发 ERR trap 并退出
run_step "step3" echo "world"           # 不会执行到这里
