#!/bin/bash
###############################################################################
# 在 EMR Master 上构建 PyFlink venv.zip
# 用于 yarn-application 模式提交 PyFlink 作业
#
# venv.zip 包含 apache-flink 及其依赖，ship 到 YARN container 后
# 作为 Python 运行时环境
###############################################################################

set -euo pipefail

VENV_DIR="/home/hadoop/pyflink-venv"
VENV_ZIP="/home/hadoop/pyflink-venv.zip"
FLINK_VERSION="1.20.0"

echo "=== 构建 PyFlink venv ==="

# 清理旧的
rm -rf "${VENV_DIR}" "${VENV_ZIP}"

# 创建 venv
echo "[1/4] 创建 Python 虚拟环境..."
python3 -m venv "${VENV_DIR}"

# 激活并安装依赖
echo "[2/4] 安装 apache-flink==${FLINK_VERSION}..."
source "${VENV_DIR}/bin/activate"
pip install --upgrade pip -q
pip install "apache-flink==${FLINK_VERSION}" -q
deactivate

echo "[3/4] 验证安装..."
"${VENV_DIR}/bin/python3" -c "import pyflink; print(f'PyFlink {pyflink.__version__} OK')"
"${VENV_DIR}/bin/python3" -c "import google.protobuf; print(f'protobuf {google.protobuf.__version__} OK')"

# 打包
echo "[4/4] 打包 venv.zip..."
cd /home/hadoop
zip -r -q "${VENV_ZIP}" pyflink-venv/

echo ""
echo "✓ venv.zip 构建完成"
ls -lh "${VENV_ZIP}"
echo "路径: ${VENV_ZIP}"
