#!/usr/bin/env bash
# ============================================================
# test_pipeline_lib.sh — pipeline_lib.sh 自动化测试脚本
# 兼容 macOS Bash 3.2 与 Linux Bash 4+/5+
# ============================================================

set -Eeuo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PIPELINE_LIB="${SCRIPT_DIR}/pipeline_lib.sh"

if [ ! -f "$PIPELINE_LIB" ]; then
    printf 'ERROR: 未找到被测库文件: %s\n' "$PIPELINE_LIB" >&2
    exit 1
fi

tmp_base="${TMPDIR:-/tmp}"
tmp_base="${tmp_base%/}"
TMP_ROOT="$(mktemp -d "${tmp_base}/test_pipeline_lib.XXXXXX")"
cleanup() {
    rm -rf "$TMP_ROOT"
}
trap cleanup EXIT

# 检测 /bin/sh 是否为 Bash（macOS 上为 Bash 3.2 POSIX 模式；Debian/Ubuntu 上通常为 dash）
SH_IS_BASH=0
if sh -c '[ -n "${BASH_VERSION:-}" ]' 2>/dev/null; then
    SH_IS_BASH=1
else
    printf '[NOTE] 当前系统 /bin/sh 非 Bash（例如 dash），sh_x 用例将回退使用 bash --posix -x\n'
fi

PASS_COUNT=0
FAIL_COUNT=0
TOTAL_COUNT=0
CURRENT_CASE_FAILED=0

record_failure() {
    local desc=$1
    printf '  [FAIL] %s\n' "$desc" >&2
    CURRENT_CASE_FAILED=1
}

run_with_shell() {
    local runner=$1
    local script_path=$2

    case "$runner" in
        bash)
            bash "$script_path"
            ;;
        sh_x)
            if [ "$SH_IS_BASH" -eq 1 ]; then
                sh -x "$script_path"
            else
                bash --posix -x "$script_path"
            fi
            ;;
        *)
            printf 'ERROR: 未知 runner: %s\n' "$runner" >&2
            return 2
            ;;
    esac
}

# 日志正则前缀（避免 sh -x 产生的 + 追踪行造成误匹配）
RE_INFO='^\[INFO\]  [0-9]{4}-[0-9]{2}-[0-9]{2} [0-9]{2}:[0-9]{2}:[0-9]{2} '
RE_ERROR='^\[ERROR\] [0-9]{4}-[0-9]{2}-[0-9]{2} [0-9]{2}:[0-9]{2}:[0-9]{2} '

assert_eq() {
    local actual=$1
    local expected=$2
    local desc=$3
    if [ "$actual" != "$expected" ]; then
        record_failure "$desc (期望='$expected', 实际='$actual')"
    fi
}

assert_file_empty() {
    local file=$1
    local desc=$2
    if [ -s "$file" ]; then
        record_failure "$desc (文件非空: $file)"
    fi
}

assert_file_missing() {
    local file=$1
    local desc=$2
    if [ -e "$file" ]; then
        record_failure "$desc (文件不应存在: $file)"
    fi
}

assert_ere_present() {
    local file=$1
    local pattern=$2
    local desc=$3
    if ! grep -Eq "$pattern" "$file"; then
        record_failure "$desc (未匹配到正则: $pattern)"
    fi
}

assert_ere_absent() {
    local file=$1
    local pattern=$2
    local desc=$3
    if grep -Eq "$pattern" "$file"; then
        record_failure "$desc (不应匹配正则: $pattern)"
    fi
}

assert_ere_count() {
    local file=$1
    local pattern=$2
    local expected=$3
    local desc=$4
    local actual
    actual=$(grep -Ec "$pattern" "$file" || true)
    if [ "$actual" -ne "$expected" ]; then
        record_failure "$desc (匹配次数期望=$expected, 实际=$actual, 正则=$pattern)"
    fi
}

assert_file_matches_text() {
    local file=$1
    local expected=$2
    local desc=$3
    local actual
    actual=$(cat "$file")
    if [ "$actual" != "$expected" ]; then
        record_failure "$desc (期望内容:\n$expected\n实际内容:\n$actual)"
    fi
}

assert_console_mode() {
    local runner=$1
    local mode=$2
    local expect_failure=$3
    local stdout_file=$4
    local stderr_file=$5

    case "$mode" in
        default|0)
            assert_file_empty "$stdout_file" "mode=$mode 时 stdout 应为空"
            if [ "$runner" = "bash" ]; then
                assert_file_empty "$stderr_file" "bash + mode=$mode 时 stderr 应为空"
            else
                assert_ere_absent "$stderr_file" '^\[(INFO|WARN|ERROR|DEBUG)\]' \
                    "sh -x + mode=$mode 时 stderr 不应输出业务日志"
            fi
            ;;
        1)
            assert_ere_present "$stdout_file" "${RE_INFO}>>> START: " \
                "mode=1 时 stdout 应包含 >>> START 日志"
            assert_ere_present "$stdout_file" "${RE_INFO}Total elapsed: [0-9]+s$" \
                "mode=1 时 stdout 应包含 Total elapsed 日志"
            if [ "$expect_failure" -eq 1 ]; then
                assert_ere_present "$stderr_file" "${RE_ERROR}" \
                    "mode=1 失败用例时 stderr 应包含 [ERROR] 日志"
            fi
            ;;
    esac
}

format_init_call() {
    local case_name=$1
    local log_dir=$2
    local mode=$3

    case "$mode" in
        default)
            printf 'pipeline_init "%s" "%s"\n' "$case_name" "$log_dir"
            ;;
        0|1)
            printf 'pipeline_init "%s" "%s" %s\n' "$case_name" "$log_dir" "$mode"
            ;;
    esac
}

generate_case_script() {
    local scenario=$1
    local mode=$2
    local case_name=$3
    local log_dir=$4
    local script_path=$5
    local results_file=$6
    local marker_file=$7

    local init_line
    init_line=$(format_init_call "$case_name" "$log_dir" "$mode")

    {
        printf 'source "%s"\n' "$PIPELINE_LIB"
        printf '%s\n' "$init_line"

        case "$scenario" in
            try_step_success)
                cat <<EOF
try_step "step ok | alpha" echo "alpha_payload"
printf 'step_after_ok=[%s]\n' "\${PIPELINE_CURRENT_STEP}" >> "$results_file"
TEST_PREFIX_VAR=ok42 try_step "step_env_prefix" bash -c 'printf "ENV=%s\n" "\${TEST_PREFIX_VAR:-unset}"'
printf 'step_after_prefix=[%s] leaked=[%s]\n' "\${PIPELINE_CURRENT_STEP}" "\${TEST_PREFIX_VAR:-unset}" >> "$results_file"
EOF
                ;;
            try_step_caught_or_rc)
                cat <<EOF
for code in 1 3 7; do
    rc=0
    try_step "fail_rc_\${code}" bash -c "exit \${code}" || rc=\$?
    printf 'code=%s rc=%s step=[%s]\n' "\$code" "\$rc" "\${PIPELINE_CURRENT_STEP}" >> "$results_file"
done
rc=0
try_step "pass_after_fail" echo "still_running" || rc=\$?
printf 'after_pass rc=%s step=[%s]\n' "\$rc" "\${PIPELINE_CURRENT_STEP}" >> "$results_file"
EOF
                ;;
            try_step_caught_or_return_loop)
                cat <<EOF
process_item() {
    local item=\$1
    case "\$item" in
        item_a)
            try_step "\${item}_step1" bash -c 'exit 1' || return \$?
            try_step "\${item}_step2" echo "SHOULD_NOT_RUN_\${item}" || return \$?
            ;;
        item_b)
            try_step "\${item}_step1" echo "ok_\${item}_1" || return \$?
            try_step "\${item}_step2" echo "ok_\${item}_2" || return \$?
            ;;
        item_c)
            try_step "\${item}_step1" echo "ok_\${item}_1" || return \$?
            try_step "\${item}_step2" bash -c 'exit 7' || return \$?
            try_step "\${item}_step3" echo "SHOULD_NOT_RUN_\${item}" || return \$?
            ;;
        item_d)
            try_step "\${item}_step1" echo "ok_\${item}_1" || return \$?
            try_step "\${item}_step2" echo "ok_\${item}_2" || return \$?
            ;;
    esac
}

for item in item_a item_b item_c item_d; do
    rc=0
    process_item "\$item" || rc=\$?
    printf '%s rc=%s step=[%s]\n' "\$item" "\$rc" "\${PIPELINE_CURRENT_STEP}" >> "$results_file"
done
EOF
                ;;
            try_step_caught_if_not)
                cat <<EOF
for code in 1 0 3 7; do
    if ! try_step "if_step_\${code}" bash -c "exit \${code}"; then
        printf 'branch=then code=%s step=[%s]\n' "\$code" "\${PIPELINE_CURRENT_STEP}" >> "$results_file"
    else
        printf 'branch=else code=%s step=[%s]\n' "\$code" "\${PIPELINE_CURRENT_STEP}" >> "$results_file"
    fi
done
if try_step "if_else_3" bash -c 'exit 3'; then
    printf 'unexpected_then\n' >> "$results_file"
else
    rc=\$?
    printf 'if_else rc=%s step=[%s]\n' "\$rc" "\${PIPELINE_CURRENT_STEP}" >> "$results_file"
fi
EOF
                ;;
            try_step_uncaught_failure)
                cat <<EOF
try_step "uncaught_boom" bash -c 'exit 7'
printf 'UNREACHABLE\n' > "$marker_file"
EOF
                ;;
            run_step_unchanged_success)
                cat <<EOF
run_step "legacy_ok" echo "legacy_payload"
printf 'step_after_legacy_ok=[%s]\n' "\${PIPELINE_CURRENT_STEP}" >> "$results_file"
EOF
                ;;
            run_step_unchanged_failure)
                cat <<EOF
run_step "legacy_boom" bash -c 'exit 5'
printf 'UNREACHABLE\n' > "$marker_file"
EOF
                ;;
            *)
                printf 'ERROR: 未知场景: %s\n' "$scenario" >&2
                return 2
                ;;
        esac
    } > "$script_path"
}

verify_case() {
    local scenario=$1
    local runner=$2
    local mode=$3
    local script_path=$4
    local actual_rc=$5
    local stdout_file=$6
    local stderr_file=$7
    local log_file=$8
    local results_file=$9
    local marker_file=${10}

    case "$scenario" in
        try_step_success)
            assert_eq "$actual_rc" "0" "try_step_success 退出码应为 0"
            assert_ere_present "$log_file" "${RE_INFO}>>> START: step ok \| alpha$" "应记录 >>> START"
            assert_ere_present "$log_file" "${RE_INFO}<<< DONE:  step ok \| alpha \(耗时 [0-9]+s\)$" "应记录 <<< DONE"
            assert_ere_present "$log_file" "${RE_INFO}>>> START: step_env_prefix$" "应记录带环境变量前缀步骤 START"
            assert_ere_present "$log_file" "${RE_INFO}<<< DONE:  step_env_prefix \(耗时 [0-9]+s\)$" "应记录带环境变量前缀步骤 DONE"
            assert_ere_present "$log_file" '^ENV=ok42$' "环境变量前缀应传入命令"
            assert_ere_absent "$log_file" "${RE_ERROR}<<< FAIL:  " "成功路径不应有 <<< FAIL"
            assert_ere_absent "$log_file" "${RE_ERROR}Pipeline FAILED at line " "成功路径不应触发 ERR trap"
            assert_file_matches_text "$results_file" $'step_after_ok=[]\nstep_after_prefix=[] leaked=[unset]' \
                "成功后应清空 PIPELINE_CURRENT_STEP 且不泄漏环境变量前缀"
            assert_console_mode "$runner" "$mode" 0 "$stdout_file" "$stderr_file"
            ;;

        try_step_caught_or_rc)
            assert_eq "$actual_rc" "0" "try_step_caught_or_rc 退出码应为 0"
            assert_ere_absent "$log_file" "${RE_ERROR}Pipeline FAILED at line " "捕获失败不应触发 ERR trap"
            assert_ere_absent "$log_file" "${RE_ERROR}Step '.*' failed with exit code " "捕获失败不应执行 _on_error"
            for code in 1 3 7; do
                assert_ere_present "$log_file" "${RE_INFO}>>> START: fail_rc_${code}$" "应记录 fail_rc_${code} START"
                assert_ere_present "$log_file" "${RE_ERROR}<<< FAIL:  fail_rc_${code} \(exit=${code}, 耗时 [0-9]+s\)$" \
                    "应记录 fail_rc_${code} FAIL"
                assert_ere_absent "$log_file" "${RE_INFO}<<< DONE:  fail_rc_${code} " \
                    "fail_rc_${code} 不应记录 <<< DONE"
            done
            assert_ere_present "$log_file" "${RE_INFO}<<< DONE:  pass_after_fail \(耗时 [0-9]+s\)$" \
                "后续成功步骤应记录 <<< DONE"
            assert_file_matches_text "$results_file" \
                $'code=1 rc=1 step=[fail_rc_1]\ncode=3 rc=3 step=[fail_rc_3]\ncode=7 rc=7 step=[fail_rc_7]\nafter_pass rc=0 step=[]' \
                "|| rc=\$? 应精确捕获退出码并保留 PIPELINE_CURRENT_STEP"
            assert_console_mode "$runner" "$mode" 1 "$stdout_file" "$stderr_file"
            ;;

        try_step_caught_or_return_loop)
            assert_eq "$actual_rc" "0" "try_step_caught_or_return_loop 退出码应为 0"
            assert_ere_absent "$log_file" "${RE_ERROR}Pipeline FAILED at line " "循环内捕获失败不应触发 ERR trap"
            assert_ere_present "$log_file" "${RE_ERROR}<<< FAIL:  item_a_step1 \(exit=1, 耗时 [0-9]+s\)$" "item_a_step1 应记录 FAIL"
            assert_ere_absent "$log_file" "${RE_INFO}>>> START: item_a_step2$" "item_a 失败后应跳过 step2"
            assert_ere_absent "$log_file" "${RE_INFO}<<< DONE:  item_a_step1 " "item_a_step1 不应记录 DONE"
            assert_ere_present "$log_file" "${RE_INFO}<<< DONE:  item_b_step2 " "item_b 应正常完成"
            assert_ere_present "$log_file" "${RE_INFO}<<< DONE:  item_c_step1 " "item_c_step1 应完成"
            assert_ere_present "$log_file" "${RE_ERROR}<<< FAIL:  item_c_step2 \(exit=7, 耗时 [0-9]+s\)$" "item_c_step2 应记录 FAIL"
            assert_ere_absent "$log_file" "${RE_INFO}>>> START: item_c_step3$" "item_c 失败后应跳过 step3"
            assert_ere_absent "$log_file" "${RE_INFO}<<< DONE:  item_c_step2 " "item_c_step2 不应记录 DONE"
            assert_ere_present "$log_file" "${RE_INFO}<<< DONE:  item_d_step2 " "item_d 应正常完成"
            assert_file_matches_text "$results_file" \
                $'item_a rc=1 step=[item_a_step1]\nitem_b rc=0 step=[]\nitem_c rc=7 step=[item_c_step2]\nitem_d rc=0 step=[]' \
                "|| return \$? 应保留失败步骤名并允许循环继续执行"
            assert_console_mode "$runner" "$mode" 1 "$stdout_file" "$stderr_file"
            ;;

        try_step_caught_if_not)
            assert_eq "$actual_rc" "0" "try_step_caught_if_not 退出码应为 0"
            assert_ere_absent "$log_file" "${RE_ERROR}Pipeline FAILED at line " "if ! try_step 不应触发 ERR trap"
            for code in 1 3 7; do
                assert_ere_present "$log_file" "${RE_ERROR}<<< FAIL:  if_step_${code} \(exit=${code}, 耗时 [0-9]+s\)$" \
                    "if_step_${code} 应记录 FAIL"
                assert_ere_absent "$log_file" "${RE_INFO}<<< DONE:  if_step_${code} " \
                    "if_step_${code} 不应记录 DONE"
            done
            assert_ere_present "$log_file" "${RE_INFO}<<< DONE:  if_step_0 \(耗时 [0-9]+s\)$" "if_step_0 应记录 DONE"
            assert_ere_present "$log_file" "${RE_ERROR}<<< FAIL:  if_else_3 \(exit=3, 耗时 [0-9]+s\)$" "if_else_3 应记录 FAIL"
            assert_ere_absent "$log_file" "${RE_INFO}<<< DONE:  if_else_3 " "if_else_3 不应记录 DONE"
            assert_file_matches_text "$results_file" \
                $'branch=then code=1 step=[if_step_1]\nbranch=else code=0 step=[]\nbranch=then code=3 step=[if_step_3]\nbranch=then code=7 step=[if_step_7]\nif_else rc=3 step=[if_else_3]' \
                "if ! 与 if ... else 应正确分支、保留步骤名并继续循环"
            assert_console_mode "$runner" "$mode" 1 "$stdout_file" "$stderr_file"
            ;;

        try_step_uncaught_failure)
            local expected_line
            expected_line=$(grep -n '^try_step "uncaught_boom"' "$script_path" | cut -d: -f1)
            assert_eq "$actual_rc" "7" "未捕获 try_step 失败应原样退出 7"
            assert_file_missing "$marker_file" "未捕获 try_step 失败后不应执行后续语句"
            assert_ere_present "$log_file" "${RE_INFO}>>> START: uncaught_boom$" "应记录 >>> START"
            assert_ere_present "$log_file" "${RE_ERROR}<<< FAIL:  uncaught_boom \(exit=7, 耗时 [0-9]+s\)$" "应记录 <<< FAIL"
            assert_ere_absent "$log_file" "${RE_INFO}<<< DONE:  uncaught_boom " "不应记录 <<< DONE"
            assert_ere_present "$log_file" "${RE_ERROR}Step 'uncaught_boom' failed with exit code 7$" \
                "ERR trap 应记录准确步骤名与退出码"
            assert_ere_present "$log_file" "${RE_ERROR}Pipeline FAILED at line ${expected_line}$" \
                "ERR trap 应指向调用方行号 ${expected_line}"
            assert_ere_count "$log_file" "${RE_ERROR}Pipeline FAILED at line " 1 \
                "ERR trap 应只触发一次"
            assert_ere_present "$log_file" "${RE_INFO}Total elapsed: [0-9]+s$" "EXIT trap 应正常收尾"
            assert_console_mode "$runner" "$mode" 1 "$stdout_file" "$stderr_file"
            ;;

        run_step_unchanged_success)
            assert_eq "$actual_rc" "0" "run_step 成功退出码应为 0"
            assert_ere_present "$log_file" "${RE_INFO}>>> START: legacy_ok$" "run_step 应记录 >>> START"
            assert_ere_present "$log_file" "${RE_INFO}<<< DONE:  legacy_ok \(耗时 [0-9]+s\)$" "run_step 应记录 <<< DONE"
            assert_ere_absent "$log_file" "${RE_ERROR}<<< FAIL:  " "run_step 成功不应记录 <<< FAIL"
            assert_ere_absent "$log_file" "${RE_ERROR}Pipeline FAILED at line " "run_step 成功不应触发 ERR trap"
            assert_file_matches_text "$results_file" 'step_after_legacy_ok=[]' "run_step 成功后应清空 PIPELINE_CURRENT_STEP"
            assert_console_mode "$runner" "$mode" 0 "$stdout_file" "$stderr_file"
            ;;

        run_step_unchanged_failure)
            assert_eq "$actual_rc" "5" "run_step 未捕获失败退出码应为 5"
            assert_file_missing "$marker_file" "run_step 失败后不应执行后续语句"
            assert_ere_present "$log_file" "${RE_INFO}>>> START: legacy_boom$" "run_step 应记录 >>> START"
            assert_ere_absent "$log_file" "${RE_ERROR}<<< FAIL:  " "run_step 原有行为不打印 <<< FAIL"
            assert_ere_absent "$log_file" "${RE_INFO}<<< DONE:  legacy_boom " "run_step 失败不应记录 <<< DONE"
            assert_ere_present "$log_file" "${RE_ERROR}Step 'legacy_boom' failed with exit code 5$" \
                "run_step 失败应携带步骤名与退出码 5 触发 ERR trap"
            assert_ere_present "$log_file" "${RE_ERROR}Pipeline FAILED at line [0-9]+$" \
                "run_step 失败应触发 ERR trap"
            assert_ere_present "$log_file" "${RE_INFO}Total elapsed: [0-9]+s$" "EXIT trap 应正常收尾"
            assert_console_mode "$runner" "$mode" 1 "$stdout_file" "$stderr_file"
            ;;
    esac
}

run_one_case() {
    local scenario=$1
    local runner=$2
    local mode=$3

    TOTAL_COUNT=$(( TOTAL_COUNT + 1 ))
    CURRENT_CASE_FAILED=0

    local case_id="${scenario}__${runner}__mode_${mode}"
    local case_dir="${TMP_ROOT}/${case_id}"
    local log_dir="${case_dir}/logs"
    local script_path="${case_dir}/case.sh"
    local results_file="${case_dir}/results.txt"
    local marker_file="${case_dir}/unreachable.marker"
    local stdout_file="${case_dir}/stdout.txt"
    local stderr_file="${case_dir}/stderr.txt"
    local rc_file="${case_dir}/rc.txt"

    mkdir -p "$log_dir"
    : > "$results_file"

    generate_case_script "$scenario" "$mode" "$case_id" "$log_dir" "$script_path" "$results_file" "$marker_file"

    # 通过 3>&1 管道分组确保 log_console=1 下的异步 tee/awk 子进程全部写完并退出后才继续校验
    {
        {
            local rc=0
            run_with_shell "$runner" "$script_path" || rc=$?
            printf '%s\n' "$rc" > "$rc_file"
        } 2>&1 >&3 | cat > "$stderr_file"
    } 3>&1 | cat > "$stdout_file"

    local actual_rc
    actual_rc=$(cat "$rc_file")

    local log_file=""
    local log_count=0
    local f
    for f in "${log_dir}"/*.log; do
        [ -e "$f" ] || continue
        log_file="$f"
        log_count=$(( log_count + 1 ))
    done

    if [ "$log_count" -ne 1 ]; then
        record_failure "期望生成 1 个日志文件，实际=${log_count} ($log_dir)"
    else
        verify_case "$scenario" "$runner" "$mode" "$script_path" "$actual_rc" \
            "$stdout_file" "$stderr_file" "$log_file" "$results_file" "$marker_file"
    fi

    if [ "$CURRENT_CASE_FAILED" -eq 0 ]; then
        PASS_COUNT=$(( PASS_COUNT + 1 ))
        printf '[PASS] %s\n' "$case_id"
    else
        FAIL_COUNT=$(( FAIL_COUNT + 1 ))
        printf '[FAIL] %s (case_dir=%s)\n' "$case_id" "$case_dir" >&2
        if [ -n "$log_file" ] && [ -f "$log_file" ]; then
            printf '  --- log tail (%s) ---\n' "$log_file" >&2
            tail -n 30 "$log_file" >&2
        fi
    fi
}

main() {
    local scenarios=(
        "try_step_success"
        "try_step_caught_or_rc"
        "try_step_caught_or_return_loop"
        "try_step_caught_if_not"
        "try_step_uncaught_failure"
        "run_step_unchanged_success"
        "run_step_unchanged_failure"
    )
    local runners=("bash" "sh_x")
    local modes=("default" "0" "1")

    local scenario runner mode
    for scenario in "${scenarios[@]}"; do
        for runner in "${runners[@]}"; do
            for mode in "${modes[@]}"; do
                run_one_case "$scenario" "$runner" "$mode"
            done
        done
    done

    printf '========================================\n'
    printf 'Summary: %d/%d passed, %d failed\n' "$PASS_COUNT" "$TOTAL_COUNT" "$FAIL_COUNT"
    printf '========================================\n'

    [ "$FAIL_COUNT" -eq 0 ]
}

main "$@"
