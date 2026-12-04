#!/usr/bin/env bash
# =============================================================================
# mini-etcd 纯读极限测试（minietcd.v1.KV/Get）
#
# 目的：验证 ReadIndex 线性一致读的并发性能。
#
# 说明：Get 会先执行 ReadIndex 屏障（并发请求会被合并成一批，只触发一轮
#      心跳），再从本地 MVCC 读取，因此 Leader 和 Follower 都能直接服务读
#      请求。默认按前置要求打到自动探测出的 Leader；如果想对比 Follower
#      上的 ReadIndex 性能，可以用 -l 指定一个 Follower 节点。
#
# 流程：
#   1. 通过 docker logs 自动探测 Leader（匹配 "became leader at term N"，
#      取 term 最大的节点，并用 x-mini-etcd-forwarded 探测请求校验）。
#   2. 确保 stress_key 已存在（预热写入一次）。
#   3. 用 ghz 对 minietcd.v1.KV/Get 发起压测。
#   4. ghz 原始输出与摘要保存到
#      docs/benchmarks/stress_test/<时间戳>_get/ 目录。
#
# 用法：
#   ./scripts/stress_get.sh                    # 默认 200 并发 / 100000 请求
#   ./scripts/stress_get.sh -c 400 -n 200000   # 自定义并发与请求数
#   ./scripts/stress_get.sh -l 3               # 指定 Node 3（可用于对比 Follower 读）
#   ./scripts/stress_get.sh --port-base 10001  # gRPC 端口基准（默认 10001）
#   ./scripts/stress_get.sh -h                 # 查看帮助
#
# 依赖：docker（集群必须已启动）、ghz、certs/ 下的 mTLS 客户端证书。
#      grpcurl 可选；有则用于校验探测到的 Leader，没有则信任日志结果。
# =============================================================================
set -euo pipefail

# =================== 默认参数 ===================
CONCURRENCY=200                       # -c：并发数（读不落盘，可以比写更高）
REQUESTS=100000                       # -n：总请求数
GRPC_PORT_BASE=10001                  # gRPC 端口基准，Node N 的端口 = 基准 + N - 1
LEADER_ID=""                          # -l：手动指定目标节点 ID
STRESS_KEY="stress_key"
STRESS_VALUE="mini-etcd-stress-value"
CONTAINER_PREFIX="${CONTAINER_PREFIX:-minietcd}"
CERT_DIR="${CERT_DIR:-./certs}"
# ================================================

GREEN='\033[0;32m'
RED='\033[0;31m'
YELLOW='\033[1;33m'
CYAN='\033[0;36m'
NC='\033[0m'

die()  { echo -e "${RED}❌ $*${NC}" >&2; exit 1; }
info() { echo -e "${CYAN}$*${NC}"; }

usage() {
    cat <<'EOF'
mini-etcd 纯读极限测试（KV/Get）

用法:
  ./scripts/stress_get.sh [选项]

选项:
  -c, --concurrency N   并发数（默认 200）
  -n, --requests N      总请求数（默认 100000）
  -l, --leader ID       手动指定目标节点 ID，跳过自动探测；
                        读请求可指向 Follower，用于对比 ReadIndex 性能
      --port-base PORT  gRPC 端口基准（默认 10001，Node N = PORT + N - 1）
  -h, --help            显示本帮助

示例:
  ./scripts/stress_get.sh
  ./scripts/stress_get.sh -c 400 -n 200000
  ./scripts/stress_get.sh -l 3
EOF
}

# =================== 参数解析 ===================
while [[ $# -gt 0 ]]; do
    case "$1" in
        -c|--concurrency)
            [[ $# -ge 2 ]] || die "参数 $1 缺少取值"
            CONCURRENCY="$2"; shift 2 ;;
        -n|--requests)
            [[ $# -ge 2 ]] || die "参数 $1 缺少取值"
            REQUESTS="$2"; shift 2 ;;
        -l|--leader)
            [[ $# -ge 2 ]] || die "参数 $1 缺少取值"
            LEADER_ID="$2"; shift 2 ;;
        --port-base)
            [[ $# -ge 2 ]] || die "参数 $1 缺少取值"
            GRPC_PORT_BASE="$2"; shift 2 ;;
        -h|--help)
            usage; exit 0 ;;
        *)
            die "未知参数: $1（使用 -h 查看帮助）" ;;
    esac
done

is_uint() { [[ "$1" =~ ^[1-9][0-9]*$ ]]; }
is_uint "$CONCURRENCY"    || die "-c 必须是正整数，当前为: $CONCURRENCY"
is_uint "$REQUESTS"       || die "-n 必须是正整数，当前为: $REQUESTS"
is_uint "$GRPC_PORT_BASE" || die "--port-base 必须是正整数，当前为: $GRPC_PORT_BASE"
if [[ -n "$LEADER_ID" ]]; then
    is_uint "$LEADER_ID" || die "-l 必须是正整数，当前为: $LEADER_ID"
fi

# 无论从哪个目录调用，都切到仓库根目录，保证 proto / certs 相对路径稳定。
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"
cd "$ROOT_DIR"

# =================== 依赖与证书检查 ===================
command -v docker >/dev/null 2>&1 || die "缺少依赖: docker"
command -v ghz    >/dev/null 2>&1 || die "缺少依赖: ghz"

for f in ca.crt node1.crt node1.key; do
    [[ -f "$CERT_DIR/$f" ]] || die "缺少证书 $CERT_DIR/$f，请先运行 ./generate_certs.sh"
done

HAVE_GRPCURL=0
if command -v grpcurl >/dev/null 2>&1; then
    HAVE_GRPCURL=1
fi
GRPCURL_TLS=(-cacert "$CERT_DIR/ca.crt" -cert "$CERT_DIR/node1.crt" -key "$CERT_DIR/node1.key")

# 动态发现正在运行的节点；失败时退回默认三节点拓扑。
detect_node_ids() {
    local ids
    ids=$(docker ps --format '{{.Names}}' 2>/dev/null \
        | grep -E "^${CONTAINER_PREFIX}-[0-9]+$" \
        | sed -E "s/^${CONTAINER_PREFIX}-//" \
        | sort -n \
        | tr '\n' ' ' || true)
    if [[ -z "${ids// /}" ]]; then
        ids="1 2 3"
    fi
    printf '%s\n' "$ids"
}

if [[ -n "${NODE_IDS:-}" ]]; then
    read -r -a NODE_IDS_ARR <<< "$NODE_IDS"
else
    read -r -a NODE_IDS_ARR <<< "$(detect_node_ids)"
fi
[[ "${#NODE_IDS_ARR[@]}" -gt 0 ]] || die "无法发现任何节点"

for id in "${NODE_IDS_ARR[@]}"; do
    if ! docker inspect -f '{{.State.Running}}' "${CONTAINER_PREFIX}-${id}" 2>/dev/null | grep -q 'true'; then
        die "容器 ${CONTAINER_PREFIX}-${id} 未运行，请先启动集群（docker compose up -d）"
    fi
done

# =================== Leader 探测 ===================
log_leader_term() {
    local id="$1"
    docker logs "${CONTAINER_PREFIX}-${id}" 2>&1 \
        | grep -oE 'became leader at term [0-9]+' \
        | tail -n 1 \
        | grep -oE '[0-9]+$' || true
}

log_elected_leader() {
    local id="$1" line leader term
    line=$(docker logs "${CONTAINER_PREFIX}-${id}" 2>&1 \
        | grep -oE 'elected leader [0-9]+ at term [0-9]+' \
        | tail -n 1 || true)
    if [[ -z "$line" ]]; then
        return 0
    fi
    leader=$(awk '{print $3}' <<< "$line")
    term=$(awk '{print $6}' <<< "$line")
    printf '%s %s\n' "$leader" "$term"
}

# 带 forwarded 标记的 Put：只有真正的 Leader 会执行成功；
# Follower 会因为这个标记直接返回 Unavailable（防止转发环路）。
probe_leader_port() {
    local port="$1"
    (( HAVE_GRPCURL == 1 )) || return 1
    grpcurl "${GRPCURL_TLS[@]}" -max-time 2 \
        -H 'x-mini-etcd-forwarded: 1' \
        -d "{\"key\":\"__stress_probe__\",\"value\":\"1\"}" \
        "127.0.0.1:${port}" minietcd.v1.KV/Put >/dev/null 2>&1
}

detect_leader_from_logs() {
    local id term best_id="" best_term=-1 entry leader cand_term
    for id in "${NODE_IDS_ARR[@]}"; do
        term=$(log_leader_term "$id")
        if [[ -n "$term" && "$term" -gt "$best_term" ]]; then
            best_term="$term"
            best_id="$id"
        fi
    done

    if [[ -z "$best_id" ]]; then
        for id in "${NODE_IDS_ARR[@]}"; do
            entry=$(log_elected_leader "$id")
            [[ -n "$entry" ]] || continue
            leader=${entry%% *}
            cand_term=${entry##* }
            if [[ "$cand_term" -gt "$best_term" ]]; then
                best_term="$cand_term"
                best_id="$leader"
            fi
        done
    fi

    printf '%s\n' "$best_id"
}

detect_leader() {
    if [[ -n "$LEADER_ID" ]]; then
        LEADER_PORT=$((GRPC_PORT_BASE + LEADER_ID - 1))
        info "使用手动指定的目标节点: Node ${LEADER_ID} (127.0.0.1:${LEADER_PORT})"
        return 0
    fi

    local deadline=$((SECONDS + 20)) candidate port id
    info "正在通过 docker logs 探测 Leader（匹配 \"became leader\"，取 term 最大者）..."
    while (( SECONDS < deadline )); do
        candidate=$(detect_leader_from_logs)
        if [[ -n "$candidate" ]]; then
            port=$((GRPC_PORT_BASE + candidate - 1))
            if (( HAVE_GRPCURL == 0 )) || probe_leader_port "$port"; then
                LEADER_ID="$candidate"
                LEADER_PORT="$port"
                echo -e "${GREEN}✅ 探测到 Leader: Node ${LEADER_ID} (127.0.0.1:${LEADER_PORT})${NC}"
                return 0
            fi
        fi
        sleep 1
    done

    if (( HAVE_GRPCURL == 1 )); then
        echo -e "${YELLOW}⚠️ 日志探测结果未通过 gRPC 校验，改为逐端口探测...${NC}"
        for id in "${NODE_IDS_ARR[@]}"; do
            port=$((GRPC_PORT_BASE + id - 1))
            if probe_leader_port "$port"; then
                LEADER_ID="$id"
                LEADER_PORT="$port"
                echo -e "${GREEN}✅ gRPC 探测到 Leader: Node ${LEADER_ID} (127.0.0.1:${LEADER_PORT})${NC}"
                return 0
            fi
        done
    fi

    # 最后回退到日志结果：即使 grpcurl 探测失败（例如服务端关闭了反射），
    # 也让后续预热请求做最终判断，而不是直接放弃。
    if [[ -n "$candidate" ]]; then
        LEADER_ID="$candidate"
        LEADER_PORT=$((GRPC_PORT_BASE + candidate - 1))
        echo -e "${YELLOW}⚠️ gRPC 校验失败，回退到日志探测结果: Node ${LEADER_ID} (127.0.0.1:${LEADER_PORT})${NC}"
        return 0
    fi

    die "无法探测到 Leader，请检查集群状态（docker compose ps / docker logs ${CONTAINER_PREFIX}-1）"
}

# =================== 结果目录 ===================
RESULT_DIR="docs/benchmarks/stress_test/$(date +%Y%m%d_%H%M%S)_get"
mkdir -p "$RESULT_DIR"
GHZ_OUT="$RESULT_DIR/get_ghz.txt"
WARMUP_OUT="$RESULT_DIR/warmup_put.txt"
SUMMARY_OUT="$RESULT_DIR/summary.txt"
GET_DATA="$RESULT_DIR/get_request.json"
PUT_DATA="$RESULT_DIR/put_request.json"

# Get 请求体；Put 仅用于预热，确保 stress_key 存在。
printf '{"key":"%s"}\n' "$STRESS_KEY" > "$GET_DATA"
printf '{"key":"%s","value":"%s"}\n' "$STRESS_KEY" "$STRESS_VALUE" > "$PUT_DATA"

echo -e "${YELLOW}============================================================${NC}"
echo -e "${YELLOW} mini-etcd 纯读极限测试 (KV/Get)${NC}"
echo -e "${YELLOW}============================================================${NC}"
info "结果目录 : $RESULT_DIR"
info "请求体   : $GET_DATA"
info "并发 (-c): $CONCURRENCY"
info "请求 (-n): $REQUESTS"

detect_leader

# =================== 预热：确保 key 存在 ===================
echo -e "\n${YELLOW}=== 预热：确保 ${STRESS_KEY} 存在 ===${NC}"
ghz_warmup() {
    ghz --cacert "$CERT_DIR/ca.crt" \
        --cert "$CERT_DIR/node1.crt" \
        --key "$CERT_DIR/node1.key" \
        --proto ./api/proto/kv.proto \
        --call minietcd.v1.KV/Put \
        -D "$PUT_DATA" \
        -c 1 -n 1 --timeout 5s \
        "127.0.0.1:${LEADER_PORT}" > "$WARMUP_OUT" 2>&1
}

warmup_ok=0
deadline=$((SECONDS + 20))
while (( SECONDS < deadline )); do
    if ghz_warmup && grep -q '\[OK\]' "$WARMUP_OUT"; then
        warmup_ok=1
        break
    fi
    sleep 1
done
if (( warmup_ok == 0 )); then
    cat "$WARMUP_OUT" >&2 || true
    die "预热写入失败，请检查目标节点是否就绪、TLS 证书是否匹配"
fi
echo -e "${GREEN}✅ 预热成功，${STRESS_KEY} 已存在（详见 $WARMUP_OUT）${NC}"

# =================== 压测 ===================
echo -e "\n${YELLOW}=== 开始压测：KV/Get，并发 ${CONCURRENCY}，请求 ${REQUESTS} ===${NC}"
echo -e "目标: 127.0.0.1:${LEADER_PORT} (Node ${LEADER_ID})"
echo -e "说明: Get 会先走 ReadIndex 屏障，再读本地 MVCC"
echo -e "ghz 输出将实时显示，并保存到: $GHZ_OUT\n"

set +e
ghz --cacert "$CERT_DIR/ca.crt" \
    --cert "$CERT_DIR/node1.crt" \
    --key "$CERT_DIR/node1.key" \
    --proto ./api/proto/kv.proto \
    --call minietcd.v1.KV/Get \
    -D "$GET_DATA" \
    -c "$CONCURRENCY" \
    -n "$REQUESTS" \
    "127.0.0.1:${LEADER_PORT}" 2>&1 | tee "$GHZ_OUT"
GHZ_RC=${PIPESTATUS[0]}
set -e

if (( GHZ_RC != 0 )); then
    echo -e "${YELLOW}⚠️ ghz 退出码为 ${GHZ_RC}，以下摘要基于已生成的输出。${NC}"
fi

# =================== 摘要解析 ===================
stat_value() {
    local file="$1" key="$2" raw
    raw=$(grep -m1 -E "^[[:space:]]*${key}:" "$file" 2>/dev/null || true)
    if [[ -z "$raw" ]]; then
        printf 'N/A'
        return 0
    fi
    raw="${raw#*:}"
    raw="${raw#"${raw%%[![:space:]]*}"}"
    raw="${raw%"${raw##*[![:space:]]}"}"
    printf '%s' "$raw"
}

p99_value() {
    local file="$1" raw
    raw=$(grep -m1 -E '^[[:space:]]*99 % in ' "$file" 2>/dev/null || true)
    if [[ -z "$raw" ]]; then
        printf 'N/A'
        return 0
    fi
    raw="${raw#* in }"
    raw="${raw%"${raw##*[![:space:]]}"}"
    printf '%s' "$raw"
}

ok_count() {
    local file="$1" raw
    raw=$(grep -m1 -E '^[[:space:]]*\[OK\]' "$file" 2>/dev/null || true)
    if [[ -z "$raw" ]]; then
        printf '0'
        return 0
    fi
    grep -oE '[0-9]+' <<< "$raw" | head -n 1
}

success_rate() {
    local ok="$1" count="$2"
    if [[ "$ok" =~ ^[0-9]+$ && "$count" =~ ^[0-9]+$ ]] && (( count > 0 )); then
        awk -v o="$ok" -v c="$count" 'BEGIN { printf "%.2f%%", o * 100 / c }'
    else
        printf 'N/A'
    fi
}

COUNT=$(stat_value "$GHZ_OUT" "Count")
TOTAL_TIME=$(stat_value "$GHZ_OUT" "Total")
QPS=$(stat_value "$GHZ_OUT" "Requests/sec")
AVG=$(stat_value "$GHZ_OUT" "Average")
P99=$(p99_value "$GHZ_OUT")
OK=$(ok_count "$GHZ_OUT")
RATE=$(success_rate "$OK" "$COUNT")
COMMIT=$(git rev-parse --short HEAD 2>/dev/null || echo "unknown")

{
    echo "============================================================"
    echo " mini-etcd 压测报告：纯读极限测试 (KV/Get)"
    echo "============================================================"
    echo "时间        : $(date '+%Y-%m-%d %H:%M:%S')"
    echo "代码版本    : ${COMMIT}"
    echo "目标节点    : Node ${LEADER_ID} (127.0.0.1:${LEADER_PORT})"
    echo "目标 RPC    : minietcd.v1.KV/Get"
    echo "读一致性    : ReadIndex 屏障 + 本地 MVCC"
    echo "并发 (-c)   : ${CONCURRENCY}"
    echo "请求 (-n)   : ${REQUESTS}"
    echo "------------------------------------------------------------"
    echo "完成请求数  : ${COUNT}"
    echo "成功数      : ${OK}"
    echo "成功率      : ${RATE}"
    echo "总耗时      : ${TOTAL_TIME}"
    echo "QPS         : ${QPS}"
    echo "平均延迟    : ${AVG}"
    echo "P99 延迟    : ${P99}"
    echo "------------------------------------------------------------"
    echo "请求体      : $(cat "$GET_DATA")"
    echo "请求体文件  : ${GET_DATA}"
    echo "ghz 原始输出: ${GHZ_OUT}"
    echo "============================================================"
} | tee "$SUMMARY_OUT"

echo -e "\n${GREEN}✅ 压测结束。摘要: ${SUMMARY_OUT}${NC}"
echo -e "${GREEN}   ghz 原始输出: ${GHZ_OUT}${NC}"
