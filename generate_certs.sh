#!/usr/bin/env bash
#
# 生成 mini-etcd 本地/测试环境使用的自签证书。
#
# 证书不入库（见 .gitignore），首次运行或需要重新签发时执行：
#   ./generate_certs.sh
#
# 三个节点为了简化部署共用同一张 node1 证书，因此 SAN 里同时写入了
# 容器名（Docker Compose）、localhost 和回环地址；Raft 节点之间用
# minietcd-N:800N 互连，宿主机上的 grpcurl 用 127.0.0.1:1000N 访问。
# 这三个地址都必须能通过主机名校验，否则 mTLS 握手会失败。
#
# 局域网内的其他机器用 IP 直连时，TLS 会拿拨号地址去核对 SAN，
# 所以这里还会自动把本机的局域网 IP 写进去，避免出现
#   x509: certificate is valid for 127.0.0.1, not 192.168.1.20
# 探测不到或多网卡时可以显式指定（多机部署时用 EXTRA_SAN 追加其他节点）：
#   LAN_IP=192.168.1.20 ./generate_certs.sh
#   EXTRA_SAN="IP:192.168.1.21,DNS:node-b" ./generate_certs.sh
set -euo pipefail

cd "$(dirname "$0")"

CERT_DIR="${CERT_DIR:-certs}"
DAYS="${DAYS:-3650}"

# 取本机第一个非回环 IPv4。hostname -I 是 GNU 扩展；macOS 上退回 ipconfig。
detect_lan_ip() {
    if command -v hostname >/dev/null 2>&1; then
        hostname -I 2>/dev/null | awk '{print $1}'
    elif command -v ipconfig >/dev/null 2>&1; then
        ipconfig getifaddr en0 2>/dev/null || true
    fi
}

LAN_IP="${LAN_IP:-$(detect_lan_ip)}"

SAN="DNS:localhost,DNS:minietcd-1,DNS:minietcd-2,DNS:minietcd-3,IP:127.0.0.1"
if [ -n "$LAN_IP" ]; then
    SAN="$SAN,IP:$LAN_IP"
fi
if [ -n "${EXTRA_SAN:-}" ]; then
    SAN="$SAN,$EXTRA_SAN"
fi

mkdir -p "$CERT_DIR"
cd "$CERT_DIR"

echo "生成 CA 根证书..."
openssl genrsa -out ca.key 2048
openssl req -new -x509 -days "$DAYS" -key ca.key -out ca.crt -subj "/CN=mini-etcd-ca"

echo "生成节点证书（SAN: $SAN）..."
openssl genrsa -out node1.key 2048
openssl req -new -key node1.key -out node1.csr -subj "/CN=node1" \
    -addext "subjectAltName=$SAN"

EXT_FILE="$(mktemp)"
trap 'rm -f "$EXT_FILE"' EXIT
cat > "$EXT_FILE" <<EOF
subjectAltName=$SAN
basicConstraints=critical,CA:FALSE
keyUsage=critical,digitalSignature,keyEncipherment
extendedKeyUsage=serverAuth,clientAuth
EOF

openssl x509 -req -in node1.csr -CA ca.crt -CAkey ca.key -CAcreateserial \
    -out node1.crt -days "$DAYS" -extfile "$EXT_FILE"

# openssl 默认把私钥写成 600。Docker Compose 会把本目录只读挂载进容器，
# 容器以 uid 10001 运行，读不到宿主机 uid 1000 的 600 文件，mTLS 会启动失败。
# 这是仅供测试的自签密钥，这里放宽到 644；生产环境应改用 Docker secret
# 或按容器 uid 设置属主。
chmod 644 ca.crt node1.crt node1.key

echo "证书已生成到 $PWD："
echo "  ca.crt / ca.key"
echo "  node1.crt / node1.key（三个节点共用，仅用于测试）"
if [ -n "$LAN_IP" ]; then
    echo "局域网访问地址：$LAN_IP（已写入证书 SAN）"
fi
