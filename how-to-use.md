# mini-etcd 使用指南

本文覆盖两种启动方式（终端三进程 / Docker Compose）、局域网内用 grpcurl 和 SDK 访问的注意事项，以及多机部署时与单机部署的关键差异。

---

## 0. 先建立正确的心智模型

### 0.1 一个节点 = 一个 Raft 成员 + 一个 gRPC 服务端

每个进程同时监听两类端口：

| 用途 | 默认端口 | 谁在用 |
| --- | --- | --- |
| Raft 节点间通信 | `8001` / `8002` / `8003` | 另外两个 mini-etcd 节点 |
| gRPC API | `10001` / `10002` / `10003` | grpcurl、SDK、业务客户端 |
| Prometheus metrics | `2113` / `2114` / `2115`（`2112 + id`） | Prometheus |

客户端只需要知道 gRPC 端口。Raft 端口只用于节点之间同步日志和选主。

### 0.2 三节点默认拓扑：少于 2 个节点不可用

`main.go` 默认把 1、2、3 三个节点全部 bootstrap 成 voter，quorum 是 2。因此：

- **只启动 `-id 1` 不会形成可用集群。** 写入返回 `no leader elected yet`，读取会卡在 ReadIndex 屏障上直到超时（`DeadlineExceeded`）。
- 至少启动其中两个节点，集群才会选出 Leader。
- 写请求可以发给任意节点，Follower 会转发给 Leader；读请求走 ReadIndex，同样要求当前有 Leader。

这不是 TLS 或 Docker 造成的，是 Raft quorum 的固有行为。

### 0.3 两类地址：监听地址 vs 通告地址

- **gRPC 始终监听 `0.0.0.0:<port>`**（代码里是 `net.Listen("tcp", ":"+port)`），所以只要防火墙放行，任何网卡上的客户端都能连进来。`-grpc-addr` 只决定写进成员表的**通告地址**和端口。
- **Raft 监听 `-raft-addr` 指定的地址**，同一个值也会作为本节点的通告地址写进成员表。
- 成员表里的地址用于两件事：节点间 Raft 连接、Follower 把写请求转发给 Leader。**通告地址必须是其他节点真正能访问到的地址**，不能随手写 `0.0.0.0` 或错误的 `127.0.0.1`。

对应到三种部署：

| 部署方式 | Raft 之间用 | 客户端用 |
| --- | --- | --- |
| 同一台机器跑三个 `go run` | `127.0.0.1:800N`（默认值） | `127.0.0.1:1000N` 或本机局域网 IP |
| Docker Compose | 容器名 `minietcd-N:800N` | 宿主机 `127.0.0.1:1000N`，局域网 `服务器IP:1000N` |
| 三台机器各跑一个节点 | 各自局域网 IP 或可解析的主机名 | 任意节点的局域网 IP |

容器名 `minietcd-N` 只在 Compose 创建的 `minietcd-net` 网络里能解析，宿主机和外部机器都解析不了。

### 0.4 mTLS 是双向的，证书 SAN 决定能用什么地址连接

服务端要求客户端证书（`RequireAndVerifyClientCert`），客户端也会校验服务端证书的主机名。证书 SAN 里现在包含：

```
DNS:localhost, DNS:minietcd-1..3, IP:127.0.0.1, IP:<生成证书那台机器的局域网 IP>
```

两条直接推论：

1. 用 IP 直连时，**该 IP 必须出现在 SAN 里**，否则握手报
   `x509: certificate is valid for 127.0.0.1, not 192.168.x.x`。
2. 多机部署时所有节点共用同一张测试证书，所以 SAN 要覆盖**所有节点的 IP**（节点之间互相校验时，用的也是对方被拨号的地址）。

SDK 从本版本起默认要求 TLS：`client.New(addrs)` 不带凭据会直接报错。连接 mini-etcd 用 `client.WithMTLS(...)`；只有 bufconn 测试或完全受信网络才用 `client.WithInsecure()` 显式降级。

以上是测试环境的证书用法。生产环境的证书层级、签发方、每个节点/客户端一张证书的原因，以及当前代码“认证但不授权”的边界，见第 6 节。

---

## 1. 生成证书（两种部署方式共用）

证书不随仓库提交，首次运行或需要换 SAN 时执行：

```bash
cd mini-etcd
./generate_certs.sh
```

脚本会自动探测本机第一个局域网 IPv4 并写进 SAN，输出里会打印实际写入的地址。常用覆盖方式：

```bash
# 探测不准时手动指定
LAN_IP=192.168.1.20 ./generate_certs.sh

# 多机部署：追加其他节点的 IP / 主机名
LAN_IP=192.168.1.11 \
EXTRA_SAN="IP:192.168.1.12,IP:192.168.1.13,DNS:node-b" \
./generate_certs.sh
```

生成的文件：

```
certs/ca.crt           # CA 根证书，客户端用它校验服务端
certs/ca.key           # CA 私钥，不要分发、不要提交
certs/node1.crt        # 节点/客户端共用证书（仅测试用途）
certs/node1.key        # 对应私钥（仅测试用途）
```

注意事项：

- 测试环境把 `node1.key` 权限放宽到了 `644`，否则容器里的 uid 10001 读不到宿主机 uid 1000 的 `600` 文件。生产环境应改用 Docker secret 或按容器 uid 设置属主。
- 重新生成证书后，**所有节点/容器都要重启**（进程启动时加载证书），客户端也要换成新的 `ca.crt`。
- 三个节点共用一张证书只是为了简化演示；生产环境应给每个节点、每个客户端单独签发，完整的证书层级和信任边界见第 6 节。

---

## 2. 方式一：终端 `go run` 启动三节点

### 2.1 启动

先确保 Docker Compose 已经停止，否则端口会冲突：

```bash
docker compose stop
```

必须在**仓库根目录**执行，因为证书和数据目录是相对路径（`./certs`、`./data`）。打开三个终端：

```bash
# 终端 1
go run ./cmd/mini-etcd -id 1

# 终端 2
go run ./cmd/mini-etcd -id 2

# 终端 3
go run ./cmd/mini-etcd -id 3
```

默认配置下，Raft 之间用 `127.0.0.1:800N` 互连，这正好适合三个进程都在同一台机器上的场景。等两个以上节点启动后会自动选出 Leader。

> 只启动一个节点时，`Put` 会报 `no leader elected yet`，`Get` 会超时。这不是故障。

### 2.2 本机验证

```bash
grpcurl -cacert certs/ca.crt -cert certs/node1.crt -key certs/node1.key \
  -d '{"key":"hello","value":"world"}' \
  127.0.0.1:10001 minietcd.v1.KV/Put

grpcurl -cacert certs/ca.crt -cert certs/node1.crt -key certs/node1.key \
  -d '{"key":"hello"}' \
  127.0.0.1:10001 minietcd.v1.KV/Get
```

`127.0.0.1` 和 `localhost` 都在 SAN 里，直接用即可。

### 2.3 局域网内另一台机器用 grpcurl 访问

前提：

1. 服务器防火墙放行 `10001-10003`（三节点都在同一台机器时，放行这三个 gRPC 端口即可）。
2. 客户端机器上有 `ca.crt`、`node1.crt`、`node1.key`（测试证书，通过可信渠道拷贝）。
3. 服务器证书的 SAN 包含服务器的局域网 IP。在服务器上运行 `generate_certs.sh` 时会自动写入；如果当时没探测到，用 `LAN_IP=...` 重新生成并重启节点。

在客户端机器上：

```bash
grpcurl -cacert ca.crt -cert node1.crt -key node1.key \
  -d '{"key":"hello","value":"world"}' \
  192.168.62.100:10001 minietcd.v1.KV/Put
```

连任意一个节点都可以：Follower 会在**服务器本机**把写请求转发给 Leader，客户端不需要知道谁是 Leader。

如果暂时不想重新生成证书，还有两种绕过 SAN 不匹配的方式（仅建议调试时使用）：

```bash
# 1. grpcurl 覆盖 TLS 校验名和 HTTP/2 :authority
grpcurl -cacert ca.crt -cert node1.crt -key node1.key \
  -authority minietcd-1 \
  -d '{"key":"hello"}' 192.168.62.100:10001 minietcd.v1.KV/Get

# 2. 在客户端 /etc/hosts 里把 SAN 中的名字指向服务器 IP，
#    之后直接用主机名连接，TLS 校验自然通过
# 192.168.62.100  minietcd-1
grpcurl -cacert ca.crt -cert node1.crt -key node1.key \
  -d '{"key":"hello"}' minietcd-1:10001 minietcd.v1.KV/Get
```

根因解决仍然是让 SAN 包含实际拨号的 IP 或主机名。

### 2.4 局域网内用 SDK 访问

```go
package main

import (
	"context"
	"fmt"
	"log"
	"time"

	"mini-etcd/pkg/client"
)

func main() {
	c, err := client.New(
		[]string{
			"192.168.62.100:10001",
			"192.168.62.100:10002",
			"192.168.62.100:10003",
		},
		// 客户端证书、私钥、CA。三个节点共用同一张测试证书。
		client.WithMTLS("certs/node1.crt", "certs/node1.key", "certs/ca.crt"),
		client.WithCallTimeout(3*time.Second),
	)
	if err != nil {
		log.Fatalf("client.New: %v", err)
	}
	defer c.Close()

	ctx := context.Background()
	if err := c.Put(ctx, "hello", "world", 0); err != nil {
		log.Fatalf("Put: %v", err)
	}
	v, err := c.Get(ctx, "hello")
	if err != nil {
		log.Fatalf("Get: %v", err)
	}
	fmt.Println("hello =", v)
}
```

说明：

- `WithMTLS` 留空 `ServerName`，gRPC 会用实际拨号地址去校验 SAN。拨 `192.168.62.100` 就要求证书里有这个 IP，拨 `minietcd-1` 就要求有这个名字。
- SDK 默认按轮询选节点，只有在 `codes.Unavailable` 时才换节点重试，业务侧不需要感知 Leader。
- 不要把 `WithInsecure()` 用到真实集群上：服务端要求 mTLS，明文客户端会报 `tls: first record does not look like a TLS handshake`。

---

## 3. 方式二：Docker Compose 一键启动三节点

### 3.1 启动

```bash
cd mini-etcd
./generate_certs.sh          # 首次启动前必须执行
docker compose up -d --build
docker compose ps
```

Compose 会把 `./certs` 只读挂载到每个容器的 `/app/certs`，因此容器和宿主机客户端用的是同一套 CA。数据写在命名卷 `node1-data` / `node2-data` / `node3-data` 里。

集群内部：

- Raft 互连：`minietcd-1:8001`、`minietcd-2:8002`、`minietcd-3:8003`
- Follower 转发：`minietcd-N:1000N`
- 这两种名字只存在于 `minietcd-net`，由 Docker 内嵌 DNS 解析。

### 3.2 本机验证

```bash
grpcurl -cacert certs/ca.crt -cert certs/node1.crt -key certs/node1.key \
  -d '{"key":"hello","value":"world"}' \
  127.0.0.1:10001 minietcd.v1.KV/Put
```

也可以直接用 `./test_lock.sh` 做一次分布式锁冒烟测试。

### 3.3 局域网内访问

Compose 的端口映射默认发布在 `0.0.0.0`，所以局域网内其他机器可以直接访问：

| 用途 | 宿主机地址 | 局域网地址 |
| --- | --- | --- |
| gRPC | `127.0.0.1:10001-10003` | `服务器IP:10001-10003` |
| Raft | `127.0.0.1:8001-8003` | `服务器IP:8001-8003` |
| Metrics | `127.0.0.1:2113-2115` | `服务器IP:2113-2115` |

grpcurl 和 SDK 的用法与第 2.3、2.4 节完全一样，把地址换成服务器局域网 IP 即可。证书 SAN 同样必须包含这个 IP：

```bash
# 在运行 Compose 的宿主机上
LAN_IP=192.168.62.100 ./generate_certs.sh
docker compose restart
```

注意：

- **宿主机解析不了 `minietcd-1` 这类容器名**，宿主机客户端要用 `127.0.0.1` 或局域网 IP。容器内部才用容器名。
- 端口映射会把 Raft 和 metrics 也暴露到局域网。metrics 没有认证；如果不需要外部访问，删掉 compose 里对应的 `800N` / `2113-2115` 映射，只保留 gRPC。
- 在 Linux 上，Docker 的端口发布默认绕过 ufw 的 INPUT 规则。需要限制来源时，应在 `DOCKER-USER` 链或云安全组上做。
- 重新生成证书后执行 `docker compose restart`；容器只在启动时读取证书。
- 不要同时运行 Compose 和 `go run` 三节点，`10001-10003` / `8001-8003` / `2113-2115` 会全部冲突。

### 3.4 数据清理

```bash
docker compose down       # 停止并删除容器，保留命名卷
docker compose down -v    # 连同数据卷一起删除，得到全新集群
```

---

## 4. 多机部署：每台机器一个节点

单机三进程的默认配置（Raft 用 `127.0.0.1`）不能跨机器使用。假设三台机器是 `192.168.1.11`、`192.168.1.12`、`192.168.1.13`：

### 4.1 证书要覆盖所有节点 IP

在任意一台机器上生成，然后拷贝整个 `certs/` 到三台机器：

```bash
LAN_IP=192.168.1.11 \
EXTRA_SAN="IP:192.168.1.12,IP:192.168.1.13" \
./generate_certs.sh
```

原因：节点 A 用 IP 拨节点 B 时，校验的是 B 出示的证书；三个节点共用同一张证书，所以三台机器的 IP 都必须在 SAN 里。

### 4.2 每台机器上的启动命令

```bash
# 机器 192.168.1.11
go run ./cmd/mini-etcd -id 1 \
  -raft-addr 192.168.1.11:8001 \
  -grpc-addr 192.168.1.11:10001 \
  -peers "1=192.168.1.11:8001,2=192.168.1.12:8002,3=192.168.1.13:8003" \
  -grpc-peers "1=192.168.1.11:10001,2=192.168.1.12:10002,3=192.168.1.13:10003"

# 机器 192.168.1.12：-id 2，把 -raft-addr / -grpc-addr 换成自己的地址
# 机器 192.168.1.13：-id 3，同理
```

关键点：

- 三台机器的 `-peers` / `-grpc-peers` 必须**完全一致**，否则 bootstrap 出来的成员表不同，集群无法正常工作。
- `-raft-addr` 同时是 Raft 的监听地址和通告地址；`-grpc-addr` 只影响通告地址，gRPC 实际仍监听 `0.0.0.0:<port>`。
- 在多机场景不要传 `-raft-addr 0.0.0.0:800N`：这个值会被写进成员表，其他节点和之后动态加入的节点会拿到一个不可达地址。
- `-data-dir` 默认是 `./data`，WAL、快照和 bbolt 分别落在 `<data-dir>/{wal,snap,backend}/<id>`；多实例或测试时用它隔离数据。
- `-cert-file`、`-key-file`、`-ca-file` 三个参数同时为空时节点使用明文。只应在本地调试或完全受信的测试网络里这样做，生产环境必须保留 mTLS。
- 防火墙放行 `8001-8003`（节点间）和 `10001-10003`（客户端）。
- 至少两台启动后才会选出 Leader；客户端连任意一台即可。
- 如果不想用 IP，也可以给三台机器配置可解析的主机名，并把主机名加进 SAN（`EXTRA_SAN="DNS:node-a,DNS:node-b,DNS:node-c"`），然后用主机名启动和访问。

> Docker Compose 文件是为单宿主机设计的：容器名只在同一 Docker 网络内可解析。跨机器部署更推荐上面的 `go run` 方式；如果一定要用容器，需要额外的 overlay/macvlan 网络，并保证成员表里通告的地址对其他机器可达。

---

## 5. 常见错误对照表

| 现象 | 原因 | 处理 |
| --- | --- | --- |
| `no leader elected yet` | 只有 1 个节点在线，没有 quorum | 至少再启动一个节点 |
| `Get` 报 `DeadlineExceeded` | 读也要 ReadIndex，当前没有 Leader | 同上，检查节点日志和端口 |
| `x509: certificate is valid for ..., not <IP>` | 拨号地址不在证书 SAN 里 | 用 `LAN_IP` / `EXTRA_SAN` 重新生成证书并重启；或改用 SAN 中的主机名 |
| `tls: first record does not look like a TLS handshake` | 明文客户端连到了 TLS 服务端（旧镜像、旧 SDK、误用 `WithInsecure`） | 升级/重建镜像；SDK 改用 `WithMTLS` |
| `connection refused` | 节点没启动、Compose 已停、端口被占用 | `docker compose ps` / `ss -lntp`；先停掉另一套部署 |
| 另一台机器连不上，但本机正常 | 防火墙未放行，或服务只监听了回环地址 | 放行端口（gRPC 本身监听 `0.0.0.0`） |
| `no raft address for node N` | 节点 ID 不在 `-peers` 里，且没传 `-raft-addr` | 补全 `-peers` / `-raft-addr` |
| `client: TLS credentials are required` | SDK 新默认要求 TLS | 加 `WithMTLS`，或测试环境显式 `WithInsecure()` |
| `mtls: no PEM certificate found in ...` | CA 文件路径错误或内容不是 PEM | 检查是否指向 `certs/ca.crt` |
| 容器启动即退出，日志提示读不到 key | 挂载的私钥权限/属主不对 | 测试环境用 `generate_certs.sh` 生成的 `644`；生产用 secret |

---

## 6. 真实环境里的证书结构与信任边界

第 1 节生成的是**测试证书**：三个节点共用一张，SAN 里塞满了所有地址。它能跑通演示，但不能直接搬到生产。这一节说明生产环境的证书应该长什么样，以及 mTLS 在这个项目里实际保护了什么、没保护什么。

### 6.1 三层 PKI：根 CA、中间 CA、叶子证书

```
Root CA（离线保管，只用来签 Intermediate）
  └── Intermediate CA（在线，日常签发）
        ├── minietcd-1.crt    serverAuth  SAN: 10.0.0.11, node1.internal
        ├── minietcd-2.crt    serverAuth  SAN: 10.0.0.12, node2.internal
        ├── minietcd-3.crt    serverAuth  SAN: 10.0.0.13, node3.internal
        ├── app-a-client.crt  clientAuth  CN: app-a
        └── app-b-client.crt  clientAuth  CN: app-b
```

关键点：

- **每个节点一张证书，每个客户端一张证书**，各自持有自己的私钥。N 个节点 + M 个客户端 = N+M 张叶子证书。
- 所有节点和客户端只信任同一个 **CA 根证书**（`ca.crt`）；`ca.key` 永远不离开签发环境，任何节点上都不应该出现它。
- 根 CA 离线保存（签名时临时启用），中间 CA 在线负责日常签发。规模很小时可以省掉中间层，但一旦需要吊销、轮换或分环境签发，中间层是必要的。
- 本项目“三节点共用 `node1.crt`”是测试简化：SAN 同时包含 `localhost`、`minietcd-1..3`、`127.0.0.1` 和本机局域网 IP，只为了少生成几张证书。

### 6.2 为什么必须一机一证、一客户端一证

| 理由 | 共用一张证书的后果 |
| --- | --- |
| **SAN 独立** | 每张证书只需覆盖自己的地址。共用就必须把集群里所有节点、所有可能拨号的 IP 都写进同一张证书，暴露面随规模增长。 |
| **吊销粒度** | 一张私钥泄露只需吊销一张。共用就意味着所有节点和客户端一起换证、一起重启。 |
| **私钥位置** | 节点私钥放在服务器自己的 600 文件或 Secret 里；客户端私钥应留在客户端侧。共用会强迫你把同一份私钥分发到所有地方。 |
| **审计与责任** | 日志里能区分“谁发来的请求”。共用证书时，服务端看到的永远同一个身份。 |
| **最小权限** | 节点证书和服务端证书可以分平面签发；共用一张证书则天然共享全部权限。 |

客户端证书同理：每个应用、每个团队、每个环境各一张，不要所有客户端共用一张“万能证书”。

### 6.3 谁签发

| 场景 | 常见签发方式 |
| --- | --- |
| Kubernetes | cert-manager + 私有 `ClusterIssuer`，自动签发、续期并写入 Secret |
| 有 Vault | Vault PKI secrets engine，节点/应用启动时领取短期证书 |
| 公有云 | AWS Private CA、GCP CA Service、Azure Trusted Signing |
| 裸机自建 | `step-ca`、CFSSL（etcd 官方文档即用 CFSSL）、OpenSSL + 内部 CA 流程 |
| 本地开发/测试 | `generate_certs.sh` 这类自签脚本，**仅限测试** |

签发方的选择取决于你已有的基础设施，不是 mini-etcd 的约束。mini-etcd 只要求：节点和客户端都信任同一套 CA，并且能读到自己的 cert/key。

### 6.4 签发时的约定

- **扩展密钥用法**：节点证书 `extendedKeyUsage=serverAuth`；客户端证书 `clientAuth`。只有同时承担两种角色的证书才写两个（本项目测试证书就是两个都写）。
- **SAN**：只写这张证书真正会被拨号的地址。节点证书写自己的 IP/DNS，不要用通配符覆盖 IP 段。客户端证书的 SAN 不影响拨号校验，但可以用来承载身份（如 `spiffe://cluster/app-a`）。
- **有效期**：生产建议短有效期（90 天甚至更短），靠自动轮换而不是人工续期。吊销列表（CRL/OCSP）在短证书模型里通常不是主路径。
- **轮换**：本项目在进程启动时一次性加载证书（`LoadTLSConfig`），换证必须重启节点。要支持不重启轮换，需要改成 `tls.Config.GetCertificate` 回调动态读取。客户端 SDK 同理，换 `ca.crt` 后要重建 `Client`。
- **私钥保护**：文件权限 600、属主为运行用户；容器里用 Secret 挂载，不要用本项目的 `644` 测试妥协。更高要求可以放 HSM 或云 KMS。
- **信任锚分发**：每个节点和客户端只需要 `ca.crt`。分发 CA 证书是安全的；分发任何 `*.key` 都不是。

### 6.5 本项目的信任边界：mTLS 保护了什么，没保护什么

服务端用 `RequireAndVerifyClientCert` 强制校验客户端证书（[internal/config/config.go](internal/config/config.go)），并且 **Raft 传输层和 gRPC 服务端加载的是同一套 cert/key/CA**（[internal/transport/tcp_transport.go](internal/transport/tcp_transport.go)、[internal/grpcapi/grpcserver.go](internal/grpcapi/grpcserver.go)）。

由此得到两个必须知道的事实：

1. **认证 ≠ 授权。** 服务端只验证“这张证书是不是本 CA 签发的”，不检查 CN/SAN，也没有 RBAC。任何一张由该 CA 签发的客户端证书，都能调用全部 gRPC 接口。要做到“app-a 只能读写 `app-a/` 前缀”，需要在拦截器里读取
   `peer.FromContext(ctx).AuthInfo.(credentials.TLSInfo).State.VerifiedChains[0][0].Subject`
   并自己实现授权。
2. **客户端证书也能连 Raft 端口。** 因为 peer 平面和 client 平面共用同一套 CA 和同一份 TLS 配置，持有客户端证书的人可以完成到 Raft 端口的 TLS 握手。真正的 etcd 用两套独立的证书和 CA（`--peer-*` 与 `--cert-file` / `--client-cert-auth`）把这两个平面隔开；本项目还没有做这个拆分。**在拆分之前，生产环境必须在网络层限制 Raft 端口只对节点开放。**

mTLS 能保证的和不能保证的：

| mTLS 能保证 | mTLS 不负责 |
| --- | --- |
| 传输内容加密，防窃听和中间人 | 调用方能访问哪些 key（需要授权层） |
| 双方身份属于受信 CA | 节点被攻破后的数据保护（需要磁盘加密、最小权限） |
| 未持有证书的客户端无法建连 | metrics 端口认证（本项目 metrics 仍是明文） |
| 证书可吊销、可轮换 | 端口暴露面控制（Raft 端口不要发布到公网/局域网） |

### 6.6 生产改造路线

按优先级从高到低：

1. **先收网络面**：只对客户端暴露 gRPC 端口，Raft 和 metrics 端口不发布；需要跨机时用防火墙限制来源为节点 IP。
2. **换签发方式**：用 cert-manager / Vault / CFSSL / 内部 CA 替代 `generate_certs.sh`，每个节点、每个客户端单独签发。
3. **拆分 peer 平面与 client 平面**：两套证书、两套 CA，客户端证书无法再连接 Raft 端口。
4. **加授权**：在 gRPC 拦截器里按客户端证书身份做 RBAC。
5. **收紧私钥**：去掉 `644`，使用 Secret 或按运行 uid 设置属主，并接入自动轮换。

---

## 7. 上线前检查清单

- [ ] 用企业/自建 CA 替换 `generate_certs.sh` 的测试证书，每个节点和客户端单独签发。
- [ ] 拆分 peer 平面与 client 平面的证书/CA，或用防火墙把 Raft 端口限制在节点之间。
- [ ] 在服务端按客户端证书身份实现授权；当前代码只验证证书链，不区分调用方。
- [ ] 私钥不再使用 `644`，改用 Docker secret 或按运行 uid 设置属主。
- [ ] 只对客户端暴露 gRPC 端口；不要发布 Raft 和 metrics 端口。
- [ ] 多机部署时检查每台机器的通告地址、防火墙和证书 SAN。
- [ ] 规划证书轮换：当前实现换证需要重启节点/重建客户端。
- [ ] 不要把 `certs/`、`data/`、`*.key` 提交到仓库。
