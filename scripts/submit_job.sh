#!/bin/bash
###############################################################################
# EMR Flink 作业提交脚本
# 集群: j-2K0V01M0F5UX2 (us-east-1, Flink 1.20)
#
# 支持两种模式:
#   - yarn-application (默认，推荐) — 通过 venv.zip 打包 Python 依赖
#   - yarn-session (备用) — 在 YARN Session 上提交
#
# 用法:
#   ./submit_job.sh                    # yarn-application 模式提交
#   ./submit_job.sh --session          # yarn-session 模式提交
#   ./submit_job.sh --status           # 查看作业状态
#   ./submit_job.sh --stop             # 停止所有 Flink 作业
#   ./submit_job.sh --setup-venv       # 在 EMR 上构建 venv.zip
#   ./submit_job.sh --restore <path>   # 从 checkpoint 恢复作业
#
# 前置条件 (yarn-application):
#   1. EMR Master 上已构建 venv.zip (用 --setup-venv)
#   2. /home/hadoop/shipfiles/ 包含 venv.zip 和 s3_streaming_etl.py
#
# Checkpoint 恢复:
#   1. 找到最新 checkpoint: aws s3 ls s3://pcd-ue1-01/flink-checkpoints/ --recursive | grep _metadata
#   2. 恢复: ./submit_job.sh --restore s3://pcd-ue1-01/flink-checkpoints/<job-id>/chk-N
###############################################################################

set -euo pipefail

# ---------- 配置 ----------
CLUSTER_ID="j-2K0V01M0F5UX2"
REGION="us-east-1"
MASTER_INSTANCE_ID="i-0e1d0436b9e5778ff"

# S3 路径
BUCKET="pcd-ue1-01"
S3_SCRIPT="s3://${BUCKET}/flink-scripts/s3_streaming_etl.py"
LOCAL_SCRIPT="src/s3_streaming_etl.py"

# Flink 参数
FLINK_HOME="/usr/lib/flink"
PARALLELISM=2
JM_MEM="1600m"
TM_MEM="1728m"

# yarn-session 参数
SESSION_SLOTS=2

# venv.zip 路径 (EMR Master 上)
VENV_ZIP="/home/hadoop/venv.zip"
SHIPFILES_DIR="/home/hadoop/shipfiles"

# ---------- 颜色输出 ----------
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m'

info()  { echo -e "${GREEN}[INFO]${NC} $*"; }
warn()  { echo -e "${YELLOW}[WARN]${NC} $*"; }
error() { echo -e "${RED}[ERROR]${NC} $*"; }

# ---------- SSM 执行命令 ----------
ssm_run() {
    local cmd="$1"
    local timeout="${2:-30}"
    local cmd_id

    cmd_id=$(aws ssm send-command \
        --instance-ids "${MASTER_INSTANCE_ID}" \
        --document-name "AWS-RunShellScript" \
        --parameters "{\"commands\":[\"${cmd}\"],\"executionTimeout\":[\"${timeout}\"]}" \
        --region "${REGION}" \
        --query 'Command.CommandId' --output text 2>/dev/null)

    # 等待执行完成
    local wait_time=5
    if [ "$timeout" -gt 30 ]; then
        wait_time=10
    fi
    sleep "$wait_time"

    local result
    result=$(aws ssm get-command-invocation \
        --command-id "${cmd_id}" \
        --instance-id "${MASTER_INSTANCE_ID}" \
        --region "${REGION}" \
        --output json 2>/dev/null)

    local status
    status=$(echo "$result" | python3 -c "import sys,json; print(json.load(sys.stdin)['Status'])" 2>/dev/null)

    if [ "$status" = "InProgress" ]; then
        warn "命令仍在执行，等待更长时间..."
        sleep 15
        result=$(aws ssm get-command-invocation \
            --command-id "${cmd_id}" \
            --instance-id "${MASTER_INSTANCE_ID}" \
            --region "${REGION}" \
            --output json 2>/dev/null)
    fi

    echo "$result" | python3 -c "import sys,json; d=json.load(sys.stdin); print(d['StandardOutputContent'])" 2>/dev/null
    local err
    err=$(echo "$result" | python3 -c "import sys,json; d=json.load(sys.stdin); e=d.get('StandardErrorContent',''); print(e)" 2>/dev/null)
    if [ -n "$err" ] && ! echo "$err" | grep -q "^SLF4J"; then
        echo "$err" >&2
    fi
}

# ---------- 上传脚本 ----------
upload_script() {
    info "上传 ETL 脚本到 S3..."
    aws s3 cp "${LOCAL_SCRIPT}" "${S3_SCRIPT}" --region "${REGION}" --quiet
    info "  ✓ ${S3_SCRIPT}"
}

# ======================================================================
# yarn-application 模式 (默认)
# ======================================================================

prepare_shipfiles() {
    info "准备 shipfiles 目录..."
    upload_script

    ssm_run "sudo -u hadoop bash -c '
        mkdir -p ${SHIPFILES_DIR}
        aws s3 cp ${S3_SCRIPT} ${SHIPFILES_DIR}/s3_streaming_etl.py
        if [ -f ${VENV_ZIP} ]; then
            cp -f ${VENV_ZIP} ${SHIPFILES_DIR}/venv.zip
        else
            echo \"ERROR: ${VENV_ZIP} 不存在，请先运行 --setup-venv\"
            exit 1
        fi
        echo \"=== shipfiles ===\"
        ls -lh ${SHIPFILES_DIR}/
    '"
}

submit_application() {
    info "=== YARN Application 模式提交 ==="
    prepare_shipfiles

    info "提交 Flink yarn-application 作业..."
    local output
    output=$(ssm_run "sudo -u hadoop bash -c '
        ${FLINK_HOME}/bin/flink run-application -t yarn-application \\
            -Dyarn.application.name=pyflink-s3-etl \\
            -Djobmanager.memory.process.size=${JM_MEM} \\
            -Dtaskmanager.memory.process.size=${TM_MEM} \\
            -Dyarn.ship-files=${SHIPFILES_DIR} \\
            -Dpipeline.operator-chaining=false \\
            -Dpython.requirements= \\
            -pyarch shipfiles/venv.zip \\
            -pyclientexec venv.zip/venv/bin/python3 \\
            -pyexec venv.zip/venv/bin/python3 \\
            -pyfs shipfiles \\
            -pym s3_streaming_etl \\
            2>&1 | tail -15
    '" 60)

    echo "$output"

    if echo "$output" | grep -q "deployed successfully"; then
        echo ""
        info "✓ 作业提交成功! (yarn-application 模式)"
        info "  查看状态: $0 --status"
        info "  停止作业: $0 --stop"
    else
        error "提交可能失败，请检查输出"
        error "  查看 YARN 日志: yarn logs -applicationId <APP_ID>"
    fi
}

# ======================================================================
# 从 checkpoint 恢复 (yarn-application 模式)
# ======================================================================

restore_application() {
    local checkpoint_path="$1"
    if [ -z "${checkpoint_path}" ]; then
        error "缺少 checkpoint 路径参数"
        error "用法: $0 --restore s3://pcd-ue1-01/flink-checkpoints/<job-id>/chk-N"
        error ""
        error "查看可用 checkpoint:"
        error "  aws s3 ls s3://${BUCKET}/flink-checkpoints/ --recursive | grep _metadata"
        exit 1
    fi

    info "=== 从 Checkpoint 恢复 (yarn-application) ==="
    info "Checkpoint: ${checkpoint_path}"
    prepare_shipfiles

    info "恢复 Flink 作业..."
    local output
    output=$(ssm_run "sudo -u hadoop bash -c '
        ${FLINK_HOME}/bin/flink run-application -t yarn-application \\
            -Dyarn.application.name=pyflink-s3-etl-restored \\
            -Djobmanager.memory.process.size=${JM_MEM} \\
            -Dtaskmanager.memory.process.size=${TM_MEM} \\
            -Dyarn.ship-files=${SHIPFILES_DIR} \\
            -Dpipeline.operator-chaining=false \\
            -Dpython.requirements= \\
            -pyarch shipfiles/venv.zip \\
            -pyclientexec venv.zip/venv/bin/python3 \\
            -pyexec venv.zip/venv/bin/python3 \\
            -pyfs shipfiles \\
            -pym s3_streaming_etl \\
            -s ${checkpoint_path} \\
            2>&1 | tail -15
    '" 60)

    echo "$output"

    if echo "$output" | grep -q "deployed successfully"; then
        echo ""
        info "✓ 作业恢复成功! (从 checkpoint)"
        info "  查看状态: $0 --status"
        info "  停止作业: $0 --stop"
    else
        error "恢复可能失败，请检查输出"
        error "  查看 YARN 日志: yarn logs -applicationId <APP_ID>"
    fi
}
# ======================================================================
# yarn-session 模式 (备用)
# ======================================================================

submit_session() {
    info "=== YARN Session 模式提交 ==="
    upload_script

    info "启动 YARN Session 并提交作业..."
    local step_id
    step_id=$(aws emr add-steps \
        --cluster-id "${CLUSTER_ID}" \
        --region "${REGION}" \
        --steps "Type=CUSTOM_JAR,Name=Flink_Session_Submit,ActionOnFailure=CONTINUE,Jar=command-runner.jar,Args=[bash,-c,aws s3 cp ${S3_SCRIPT} /home/hadoop/s3_streaming_etl.py && ${FLINK_HOME}/bin/yarn-session.sh -d -nm FlinkSession -jm ${JM_MEM} -tm ${TM_MEM} -s ${SESSION_SLOTS} && flink run -t yarn-session -d -p ${PARALLELISM} -py /home/hadoop/s3_streaming_etl.py]" \
        --query 'StepIds[0]' \
        --output text)

    info "  Step ID: ${step_id}"

    info "等待 Step 完成..."
    aws emr wait step-complete \
        --cluster-id "${CLUSTER_ID}" \
        --region "${REGION}" \
        --step-id "${step_id}" 2>/dev/null || true

    local status
    status=$(aws emr describe-step \
        --cluster-id "${CLUSTER_ID}" \
        --region "${REGION}" \
        --step-id "${step_id}" \
        --query 'Step.Status.State' --output text)

    if [ "${status}" = "COMPLETED" ]; then
        info "✓ 作业提交成功! (yarn-session 模式)"
        info "  查看状态: $0 --status"
        info "  停止作业: $0 --stop"
    else
        error "Step 状态: ${status}"
        error "  查看日志: aws emr describe-step --cluster-id ${CLUSTER_ID} --step-id ${step_id} --region ${REGION}"
    fi
}

# ======================================================================
# 构建 venv.zip (用于 yarn-application 模式)
# ======================================================================

setup_venv() {
    info "=== 在 EMR Master 上构建 venv.zip ==="
    warn "这可能需要 5-10 分钟..."

    info "下载官方 setup-pyflink-virtual-env.sh 脚本..."
    ssm_run "sudo -u hadoop bash -c '
        cd /home/hadoop
        curl -sL https://raw.githubusercontent.com/apache/flink/release-1.20/flink-python/dev/setup-pyflink-virtual-env.sh -o setup-pyflink-virtual-env.sh
        chmod +x setup-pyflink-virtual-env.sh
        echo \"✓ 脚本已下载\"
    '"

    info "执行构建 (使用 Miniconda + apache-flink==1.20.0)..."
    ssm_run "sudo -u hadoop bash -c '
        cd /home/hadoop
        bash setup-pyflink-virtual-env.sh 2>&1 | tail -20
    '" 600

    info "验证 venv.zip..."
    ssm_run "sudo -u hadoop bash -c '
        ls -lh ${VENV_ZIP} 2>/dev/null || echo \"ERROR: venv.zip 未找到\"
    '"

    info "✓ venv.zip 构建完成"
    info "  路径: ${VENV_ZIP}"
    info "  现在可以运行: $0  (提交 yarn-application 作业)"
}

# ======================================================================
# 查看状态
# ======================================================================

check_status() {
    info "=== YARN 应用列表 ==="
    ssm_run "sudo -u hadoop yarn application -list 2>&1 | grep -v 'INFO\|SLF4J\|Connecting'"

    echo ""

    info "=== 查看 Flink 作业 ==="
    # 尝试从 YARN 应用中找到运行中的 Flink 应用
    local app_ids
    app_ids=$(ssm_run "sudo -u hadoop yarn application -list 2>&1 | grep 'Apache Flink' | grep 'RUNNING' | awk '{print \$1}'" | tr -d '[:space:]')

    if [ -n "${app_ids}" ]; then
        for app_id in ${app_ids}; do
            info "  Application: ${app_id}"
            ssm_run "sudo -u hadoop ${FLINK_HOME}/bin/flink list -t yarn-application -Dyarn.application.id=${app_id} 2>&1 | grep -E 'Running|Finished|Canceled|job|Job|RUNNING|FINISHED|CANCELED' || echo '  (无法获取作业列表)'"
        done
    else
        warn "  未找到运行中的 Flink 应用"
    fi

    echo ""
    info "=== S3 目标数据 ==="
    aws s3 ls "s3://${BUCKET}/flink-rt-target/" --region "${REGION}" 2>&1 | tail -5 || echo "  (无数据)"
}

# ======================================================================
# 停止作业
# ======================================================================

stop_job() {
    info "停止所有 Flink 作业..."

    local app_ids
    app_ids=$(ssm_run "sudo -u hadoop yarn application -list 2>&1 | grep 'Apache Flink' | grep 'RUNNING' | awk '{print \$1}'" | tr -s '[:space:]' '\n' | grep -v '^$')

    if [ -z "${app_ids}" ]; then
        warn "未找到运行中的 Flink 应用"
        return 0
    fi

    for app_id in ${app_ids}; do
        info "  Kill ${app_id}..."
        ssm_run "sudo -u hadoop yarn application -kill ${app_id} 2>&1 | tail -3"
    done

    info "✓ 所有 Flink 应用已停止"
}

# ======================================================================
# 主流程
# ======================================================================

main() {
    case "${1:-}" in
        --session|-S)
            submit_session
            ;;
        --status|-s)
            check_status
            ;;
        --stop)
            stop_job
            ;;
        --restore)
            restore_application "${2:-}"
            ;;
        --setup-venv)
            setup_venv
            ;;
        --help|-h)
            echo "用法: $0 [选项]"
            echo ""
            echo "选项:"
            echo "  (无)           yarn-application 模式提交 (默认，推荐)"
            echo "  --session, -S  yarn-session 模式提交 (备用)"
            echo "  --status, -s   查看 YARN 和 Flink 作业状态"
            echo "  --stop         停止所有 Flink 作业"
            echo "  --restore <path>  从 checkpoint 恢复作业"
            echo "  --setup-venv   在 EMR 上构建 venv.zip (首次使用需执行)"
            echo ""
            echo "yarn-application 模式前置条件:"
            echo "  1. 运行 '$0 --setup-venv' 在 EMR 上构建 venv.zip"
            echo "  2. 确保 ${LOCAL_SCRIPT} 存在"
            echo ""
            echo "Checkpoint 恢复:"
            echo "  1. 查看可用 checkpoint: aws s3 ls s3://${BUCKET}/flink-checkpoints/ --recursive | grep _metadata"
            echo "  2. 恢复: $0 --restore s3://${BUCKET}/flink-checkpoints/<job-id>/chk-N"
            echo ""
            echo "EMR 集群: ${CLUSTER_ID} (${REGION})"
            ;;
        *)
            submit_application
            ;;
    esac
}

main "$@"
