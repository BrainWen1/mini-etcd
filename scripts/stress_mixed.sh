#!/usr/bin/env bash
# =============================================================================
# mini-etcd 读写混合测试（8:2）
#
# 目的：模拟真实生产环境 8:2 的读写比例，验证系统在混合负载下的稳定性。
#
# 请求拆分：
#   1 个 ghz 进程发 Put，4 个 ghz 进程并发发 Get；
#   每个进程的请求数相同，因此写占 1/5 = 20%，读占 4/5 = 80%。
#   默认总请求 100000 = 20000 Put + 4 × 20000 Get。
#
# 流程：
#   1. 通过 docker logs 自动探测 Leader（匹配 "became leader at term N"，
#      取 term 最大的节点，并用 x-mini-etcd-forwarded 探测请求校验）。
#   2. 向 Leader 预热写入 stress_key。
#   3. 同时启动 5 个后台 ghz 进程（1 写 + 4 读），用 wait 等待全部结束。
#   4. 各进程输出分别保存，并生成 summary.txt 汇总成功率、耗时与 QPS。
#   5. 所有结果保存到 docs/benchmarks/stress_test/<时间戳>_mixed/ 目录。
#
# 用法：
#   ./scripts/stress_mixed.sh                    # 默认总并发 250 / 总请求 100000
#   ./scripts/stress_mixed.sh -c 500 -n 200000   # 自定义并发与总请求数
#   ./scripts/stress_mixed.sh -l 2               # 跳过探测，直接指定 Leader
#   ./scripts/stress_mixed.sh -h                 # 查看帮助
#
# 依赖：docker（集群必须已启动）、ghz、certs/ 下的 mTLS 客户端证书。
#      grpcurl 可选；有则用于校验探测到的 Leader，没有则信任日志结果。
#
# 注意：请求体里不要填写 requestID，否则服务端幂等去重会让绝大多数写请求
#      直接命中缓存而不真正落状态机，8:2 混合负载的结果会失真。
# =============================================================================
set -euo pipefail

# =================== 默认参数 ===================
CONCURRENCY=250                       # -c：所有 ghz 进程的总并发数
REQUESTS=100000                       # -n：所有 ghz 进程的总请求数
READ_WORKERS=4                        # 读进程数，固定 4 个，保证 8:2
GRPC_PORT_BASE=10001                  # gRPC 端口基准，Node N 的端口 = 基准 + N - 1
LEADER_ID=""                          # -l：手动指定 Leader 节点 ID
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
mini-etcd 读写混合测试（8:2：1 个写进程 + 4 个读进程）

用法:
  ./scripts/stress_mixed.sh [选项]

选项:
  -c, --concurrency N   所有 ghz 进程的总并发数（默认 250）
                        按 8:2 拆分：写 1/5，读 4/5（每个读进程再均分）
  -n, --requests N      所有进程的总请求数（默认 100000，必须能被 5 整除）
                        按 8:2 拆分：20000 Put + 4 × 20000 Get
  -l, --leader ID       手动指定 Leader 节点 ID，跳过自动探测
      --port-base PORT  gRPC 端口基准（默认 10001，Node N = PORT + N - 1）
  -h, --help            显示本帮助

示例:
  ./scripts/stress_mixed.sh
  ./scripts/stress_mixed.sh -c 500 -n 200000
  ./scripts/stress_mixed.sh -l 2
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
(( REQUESTS % 5 == 0 )) || die "-n 必须能被 5 整除（1 个写进程 + 4 个读进程，保持 8:2）"

# 按 1:4 拆分请求与并发。总并发向下取整，实际总并发会在摘要里打印。
PER_PROCESS_REQ=$(( REQUESTS / 5 ))
WRITE_REQ=$PER_PROCESS_REQ
READ_REQ=$PER_PROCESS_REQ
WRITE_CONC=$(( CONCURRENCY / 5 ))
if (( WRITE_CONC < 1 )); then
    WRITE_CONC=1
fi
READ_CONC=$(( (CONCURRENCY - WRITE_CONC) / READ_WORKERS ))
if (( READ_CONC < 1 )); then
    READ_CONC=1
fi
ACTUAL_CONC=$(( WRITE_CONC + READ_WORKERS * READ_CONC ))
ACTUAL_REQ=$(( WRITE_REQ + READ_WORKERS * READ_REQ ))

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
        info "使用手动指定的节点: Node ${LEADER_ID} (127.0.0.1:${LEADER_PORT})"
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
RESULT_DIR="docs/benchmarks/stress_test/$(date +%Y%m%d_%H%M%S)_mixed"
mkdir -p "$RESULT_DIR"
PUT_OUT="$RESULT_DIR/put_ghz.txt"
WARMUP_OUT="$RESULT_DIR/warmup_put.txt"
SUMMARY_OUT="$RESULT_DIR/summary.txt"
PUT_DATA="$RESULT_DIR/put_request.json"
GET_DATA="$RESULT_DIR/get_request.json"
GET_OUTS=()
for i in $(seq 1 "$READ_WORKERS"); do
    GET_OUTS+=("$RESULT_DIR/get_${i}_ghz.txt")
done

printf '{"key":"%s","value":"%s"}\n' "$STRESS_KEY" "$STRESS_VALUE" > "$PUT_DATA"
printf '{"key":"%s"}\n' "$STRESS_KEY" > "$GET_DATA"

echo -e "${YELLOW}============================================================${NC}"
echo -e "${YELLOW} mini-etcd 读写混合测试 (Put:Get = 2:8)${NC}"
echo -e "${YELLOW}============================================================${NC}"
info "结果目录     : $RESULT_DIR"
info "总请求 (-n)  : $REQUESTS（Put ${WRITE_REQ} + Get ${READ_WORKERS} × ${READ_REQ}）"
info "总并发 (-c)  : $CONCURRENCY（Put ${WRITE_CONC} + Get ${READ_WORKERS} × ${READ_CONC}，实际 ${ACTUAL_CONC}）"
info "请求体       : $PUT_DATA / $GET_DATA"

detect_leader

# =================== 预热 ===================
echo -e "\n${YELLOW}=== 预热：向 Leader 写入 ${STRESS_KEY} ===${NC}"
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
    die "预热写入失败，请检查 Leader 是否就绪、TLS 证书是否匹配"
fi
echo -e "${GREEN}✅ 预热成功（详见 $WARMUP_OUT）${NC}"

# =================== 并发压测 ===================
echo -e "\n${YELLOW}=== 同时启动 ${READ_WORKERS} 个读进程 + 1 个写进程 ===${NC}"
echo -e "目标: 127.0.0.1:${LEADER_PORT} (Leader Node ${LEADER_ID})"
echo -e "等待所有 ghz 进程结束，过程日志分别写入 $RESULT_DIR\n"

PIDS=()
START_NS=$(date +%s%N)

ghz --cacert "$CERT_DIR/ca.crt" \
    --cert "$CERT_DIR/node1.crt" \
    --key "$CERT_DIR/node1.key" \
    --proto ./api/proto/kv.proto \
    --call minietcd.v1.KV/Put \
    -D "$PUT_DATA" \
    -c "$WRITE_CONC" -n "$WRITE_REQ" \
    "127.0.0.1:${LEADER_PORT}" > "$PUT_OUT" 2>&1 &
PIDS+=("$!")
echo -e "${CYAN}  → Put 进程已启动 (pid $!, c=${WRITE_CONC}, n=${WRITE_REQ})${NC}"

for i in $(seq 1 "$READ_WORKERS"); do
    out="${GET_OUTS[$((i - 1))]}"
    ghz --cacert "$CERT_DIR/ca.crt" \
        --cert "$CERT_DIR/node1.crt" \
        --key "$CERT_DIR/node1.key" \
        --proto ./api/proto/kv.proto \
        --call minietcd.v1.KV/Get \
        -D "$GET_DATA" \
        -c "$READ_CONC" -n "$READ_REQ" \
        "127.0.0.1:${LEADER_PORT}" > "$out" 2>&1 &
    PIDS+=("$!")
    echo -e "${CYAN}  → Get #${i} 进程已启动 (pid $!, c=${READ_CONC}, n=${READ_REQ})${NC}"
done

FAILED_JOBS=0
for pid in "${PIDS[@]}"; do
    if ! wait "$pid"; then
        FAILED_JOBS=$((FAILED_JOBS + 1))
    fi
done
END_NS=$(date +%s%N)

ELAPSED_MS=$(( (END_NS - START_NS) / 1000000 ))
ELAPSED_S=$(awk -v ms="$ELAPSED_MS" 'BEGIN { printf "%.2f", ms / 1000 }')

if (( FAILED_JOBS > 0 )); then
    echo -e "${YELLOW}⚠️ ${FAILED_JOBS} 个 ghz 进程以非 0 状态退出，详情见各进程日志。${NC}"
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

as_uint_or_zero() {
    local v="$1"
    if [[ "$v" =~ ^[0-9]+$ ]]; then
        printf '%s' "$v"
    else
        printf '0'
    fi
}

LABELS=("Put" "Get #1" "Get #2" "Get #3" "Get #4")
FILES=("$PUT_OUT" "${GET_OUTS[@]}")
TOTAL_COUNT=0
TOTAL_OK=0
WRITE_COUNT=0
WRITE_OK=0
READ_COUNT=0
READ_OK=0
TABLE=""
TABLE+=$(printf '%-8s %8s %8s %8s %10s %12s %12s' "job" "count" "ok" "fail" "qps" "avg" "p99")$'\n'
TABLE+=$(printf '%-8s %8s %8s %8s %10s %12s %12s' "--------" "--------" "--------" "--------" "----------" "------------" "------------")$'\n'

for i in "${!FILES[@]}"; do
    f="${FILES[$i]}"
    label="${LABELS[$i]}"
    c=$(as_uint_or_zero "$(stat_value "$f" "Count")")
    ok=$(as_uint_or_zero "$(ok_count "$f")")
    if (( ok > c )); then
        ok="$c"
    fi
    fail=$((c - ok))
    qps=$(stat_value "$f" "Requests/sec")
    avg=$(stat_value "$f" "Average")
    p99=$(p99_value "$f")

    TOTAL_COUNT=$((TOTAL_COUNT + c))
    TOTAL_OK=$((TOTAL_OK + ok))
    if (( i == 0 )); then
        WRITE_COUNT=$c
        WRITE_OK=$ok
    else
        READ_COUNT=$((READ_COUNT + c))
        READ_OK=$((READ_OK + ok))
    fi

    TABLE+=$(printf '%-8s %8s %8s %8s %10s %12s %12s' \
        "$label" "$c" "$ok" "$fail" "$qps" "$avg" "$p99")$'\n'
done

READ_FAIL=$((READ_COUNT - READ_OK))
WRITE_FAIL=$((WRITE_COUNT - WRITE_OK))
TOTAL_FAIL=$((TOTAL_COUNT - TOTAL_OK))
RATE=$(success_rate "$TOTAL_OK" "$TOTAL_COUNT")
WRITE_RATE=$(success_rate "$WRITE_OK" "$WRITE_COUNT")
READ_RATE=$(success_rate "$READ_OK" "$READ_COUNT")
AGG_QPS=$(awk -v c="$TOTAL_COUNT" -v s="$ELAPSED_S" 'BEGIN { if (s > 0) printf "%.2f", c / s; else printf "N/A" }')
WRITE_QPS=$(awk -v c="$WRITE_COUNT" -v s="$ELAPSED_S" 'BEGIN { if (s > 0) printf "%.2f", c / s; else printf "N/A" }')
READ_QPS=$(awk -v c="$READ_COUNT" -v s="$ELAPSED_S" 'BEGIN { if (s > 0) printf "%.2f", c / s; else printf "N/A" }')

TABLE+=$(printf '%-8s %8s %8s %8s %10s %12s %12s' "--------" "--------" "--------" "--------" "----------" "------------" "------------")$'\n'
TABLE+=$(printf '%-8s %8s %8s %8s %10s %12s %12s' "Write" "$WRITE_COUNT" "$WRITE_OK" "$WRITE_FAIL" "$WRITE_QPS" "-" "-")$'\n'
TABLE+=$(printf '%-8s %8s %8s %8s %10s %12s %12s' "Read" "$READ_COUNT" "$READ_OK" "$READ_FAIL" "$READ_QPS" "-" "-")$'\n'
TABLE+=$(printf '%-8s %8s %8s %8s %10s %12s %12s' "Total" "$TOTAL_COUNT" "$TOTAL_OK" "$TOTAL_FAIL" "$AGG_QPS" "-" "-")$'\n'

COMMIT=$(git rev-parse --short HEAD 2>/dev/null || echo "unknown")

{
    echo "============================================================"
    echo " mini-etcd 压测报告：读写混合测试 (Put:Get = 2:8)"
    echo "============================================================"
    echo "时间          : $(date '+%Y-%m-%d %H:%M:%S')"
    echo "代码版本      : ${COMMIT}"
    echo "Leader        : Node ${LEADER_ID} (127.0.0.1:${LEADER_PORT})"
    echo "请求比例      : 1 × Put + ${READ_WORKERS} × Get = 2:8"
    echo "计划请求数    : ${ACTUAL_REQ}（Put ${WRITE_REQ} + Get ${READ_WORKERS} × ${READ_REQ}）"
    echo "计划并发数    : ${ACTUAL_CONC}（Put ${WRITE_CONC} + Get ${READ_WORKERS} × ${READ_CONC}）"
    echo "墙钟耗时      : ${ELAPSED_S} s"
    echo "------------------------------------------------------------"
    echo "完成请求数    : ${TOTAL_COUNT} / ${ACTUAL_REQ}"
    echo "成功数        : ${TOTAL_OK}"
    echo "失败数        : ${TOTAL_FAIL}"
    echo "成功率        : ${RATE}（Write ${WRITE_RATE} / Read ${READ_RATE}）"
    echo "整体 QPS      : ${AGG_QPS} req/s（按墙钟耗时计算）"
    echo "------------------------------------------------------------"
    echo "${TABLE}"
    echo "------------------------------------------------------------"
    echo "Put 请求体    : $(cat "$PUT_DATA")"
    echo "Get 请求体    : $(cat "$GET_DATA")"
    echo "读进程日志    : ${GET_OUTS[*]}"
    echo "写进程日志    : ${PUT_OUT}"
    echo "预热日志      : ${WARMUP_OUT}"
    echo "============================================================"
} | tee "$SUMMARY_OUT"

echo -e "\n${GREEN}✅ 混合压测结束。汇总: ${SUMMARY_OUT}${NC}"
echo -e "${GREEN}   各进程 ghz 原始输出: ${RESULT_DIR}/${NC}"
