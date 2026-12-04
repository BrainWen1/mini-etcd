#!/bin/bash

# 确保任何错误都能被捕获
set -e

# =================== 配置 ===================
CONCURRENCY=20                  # 压测并发数
REQUESTS=50000                  # 压测总请求数
GRPC_PORT_BASE=10000            # gRPC 端口基准
LEADER_ID=""                    # Leader ID，可以通过参数传入
# ============================================

# 颜色定义
GREEN='\033[0;32m'
RED='\033[0;31m'
YELLOW='\033[1;33m'
NC='\033[0m'

# 解析命令行参数
while [[ "$#" -gt 0 ]]; do
    case $1 in
        -l|--leader) LEADER_ID="$2"; shift ;;        # 指定 Leader ID
        -c|--concurrency) CONCURRENCY="$2"; shift ;; # 指定并发数
        -n|--requests) REQUESTS="$2"; shift ;;       # 指定请求数
        *) echo "未知参数: $1"; exit 1 ;;
    esac
    shift
done

# 服务端默认启用 mTLS，grpcurl / ghz 都必须带客户端证书。
# 证书由仓库根目录的 generate_certs.sh 生成，不随仓库提交。
CERT_DIR="./certs"
for f in ca.crt node1.crt node1.key; do
    if [ ! -f "$CERT_DIR/$f" ]; then
        echo -e "${RED}❌ 缺少证书 $CERT_DIR/$f，请先运行 ./generate_certs.sh${NC}"
        exit 1
    fi
done

# 创建结果目录
RESULT_DIR="test_results/$(date +%Y%m%d_%H%M%S)"
mkdir -p "$RESULT_DIR"

echo -e "${YELLOW}=== 1. 环境清理 & 启动集群 ===${NC}"
docker compose down -v > /dev/null 2>&1 || true
rm -rf data/ node*.log
docker compose up -d --build > /dev/null 2>&1

# 等待集群就绪
echo -e "等待集群选出 Leader..."
sleep 3

# ================= 自动探测 Leader =================
if [ -z "$LEADER_ID" ]; then
    echo -e "未指定 Leader，正在通过日志自动探测"
    for id in 1 2 3; do
        if docker logs "minietcd-$id" 2>&1 | grep -q "became leader"; then
            LEADER_ID=$id
            break
        fi
    done
    if [ -z "$LEADER_ID" ]; then
        echo -e "${RED}无法探测到 Leader，请检查集群是否正常启动${NC}"
        exit 1
    fi
fi
LEADER_PORT=$((GRPC_PORT_BASE + LEADER_ID))
echo -e "${GREEN}✅ 当前 Leader 是 Node $LEADER_ID，端口 $LEADER_PORT${NC}"

# 预热数据，方便后续一致性对比
echo -e "\n${YELLOW}=== 2. 预热测试数据 ===${NC}"
echo '{"key": "stress_test_key", "value": "initial_value"}' > put.json
grpcurl -cacert "$CERT_DIR/ca.crt" -cert "$CERT_DIR/node1.crt" -key "$CERT_DIR/node1.key" \
    -d @ 127.0.0.1:$LEADER_PORT minietcd.v1.KV/Put < put.json > /dev/null
echo "✅ 初始数据写入成功"

# ================= 开始压测 =================
echo -e "\n${YELLOW}=== 3. 开始压测 (并发 $CONCURRENCY, 请求 $REQUESTS) ===${NC}"
# 后台启动 ghz，输出重定向到文件
ghz --cacert "$CERT_DIR/ca.crt" \
    --cert "$CERT_DIR/node1.crt" \
    --key "$CERT_DIR/node1.key" \
    --proto ./api/proto/kv.proto \
    --call minietcd.v1.KV.Put \
    -D put.json \
    -c $CONCURRENCY \
    -n $REQUESTS \
    127.0.0.1:$LEADER_PORT > "$RESULT_DIR/ghz_output.log" 2>&1 &
GHZ_PID=$!

# 等待 ghz 结束
wait $GHZ_PID || true
echo -e "${GREEN}✅ 压测结束，结果已保存至 $RESULT_DIR/ghz_output.log${NC}"
