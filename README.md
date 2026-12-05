# mini-etcd：基于 Go 的强一致、高可用分布式 KV 存储引擎

[![CI Pipeline](https://github.com/BrainWen1/mini-etcd/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/BrainWen1/mini-etcd/actions/workflows/ci.yml)
[![Go 1.26.3](https://img.shields.io/badge/Go-1.26.3-00ADD8?logo=go&logoColor=white)](https://go.dev/)
[![gRPC mTLS](https://img.shields.io/badge/gRPC-mTLS-244c5a)](https://grpc.io/)
[![Raft](https://img.shields.io/badge/Consensus-etcd--io%2Fraft-4B8BBE)](https://github.com/etcd-io/raft)
[![Porcupine](https://img.shields.io/badge/Linearizability-Porcupine-6E4AFF)](https://github.com/anishathalye/porcupine)
[![Docker Compose](https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker&logoColor=white)](https://docs.docker.com/compose/)
[![GHCR](https://img.shields.io/badge/GHCR-ghcr.io%2Fbrainwen1%2Fmini--etcd-2496ED?logo=github)](https://github.com/BrainWen1/mini-etcd/pkgs/container/mini-etcd)
[![Prometheus](https://img.shields.io/badge/Observability-Prometheus%20%2B%20Grafana-E6522C?logo=prometheus&logoColor=white)](https://prometheus.io/)

mini-etcd 直接使用 [etcd-io/raft](https://github.com/etcd-io/raft) 实现 Raft 共识层，在轻量代码库中提供 `Put / Get / Delete / Range / Txn / Watch / Lease` 等接口，并通过 ReadIndex 为 KV 读提供线性一致语义。项目面向边缘计算、物联网和小型集群等资源受限场景，重点不是堆叠企业级功能，而是把“已确认写不丢、少数派不假成功、节点最终收敛”这几条最核心的分布式系统性质做扎实、做成可复现的工程验证。

> 当前阶段：核心功能与故障注入 / 一致性测试闭环已完成；已知边界与后续演进见[已知边界](#已知边界-known-limitations)与[拓展方向](#拓展方向-future-work)。

## 目录

- [核心亮点 (Highlights)](#核心亮点-highlights)
- [架构设计 (Architecture)](#架构设计-architecture)
- [快速上手 (Quick Start)](#快速上手-quick-start)
- [工程验证 (Testing & Benchmarking)](#工程验证-testing--benchmarking)
- [文档索引 (Documentation)](#文档索引-documentation)
- [已知边界 (Known Limitations)](#已知边界-known-limitations)
- [拓展方向 (Future Work)](#拓展方向-future-work)

---

## 核心亮点 (Highlights)

### 1. 强一致读写分离：Leader 转发 + ReadIndex 批量屏障

写请求可以发给任意节点：Follower 通过内部 gRPC 连接把请求原样转发给 Leader，并携带 `x-mini-etcd-forwarded` 标记，防止领导权切换时两个节点互相转发形成环路。读请求不追加 Raft 日志，而是先执行 ReadIndex 屏障确认当前 Leader 身份、等待本地状态机追平提交索引，再从本地 MVCC 读取；并发读会被合并成批次，一批只触发一轮心跳。

在 3 节点、单机 4 vCPU 的压测中，纯读达到 **21,106 QPS / P99 17.72 ms**，纯写为 **679 QPS / P99 223.07 ms**，读吞吐约为写的 **31 倍**。这条差距本质上来自“本地读”与“多数派共识写 + 落盘”的成本差异，而不是读路径的微观优化，具体来说写吞吐受限于 bbolt 的 fdatasync 与 Raft 多数派落盘的网络往返，此处数据证明了读写分离架构的收益，而非绝对极限写性能。

### 2. 崩溃安全的分层持久化：WAL + Snapshot + 异步 bbolt 刷盘

WAL 按 **64 MB 分段**；快照阈值默认 **10,000 条**已应用日志，快照后保留 **1,000 条**日志给落后节点追赶。截断 WAL 前强制 `ForceSync` 状态机，并保留最近一次 HardState 所在分段，避免丢失任期与投票信息。bbolt 关闭每次 Commit 后的 `fdatasync`，改为 **500 ms / 32 MB** 的后台批量刷盘，在写吞吐与掉电恢复窗口之间做显式取舍；进程崩溃不会丢已确认写，掉电最多回退一个同步周期，且可由 WAL 重放兜底。

真实进程测试会启动 3 个 mini-etcd 二进制、对 Leader 发送 `SIGKILL`，再用同一个 data-dir 重启。旧 Leader 仅凭 `-id` 和 `-data-dir` 就能从状态机成员表恢复 Raft/gRPC 地址并重新加入复制组。单次恢复 **8.44 s**，连续 3 次杀死不同 Leader 全部通过。

### 3. 完整的 MVCC 数据面：多版本、事务、租约、Watch 前缀树

数据按 `key\x00revision` 编码存入 bbolt，删除写墓碑；后台 GC 每 5 分钟压缩一次，保留最近 1,000 个 revision，并强制保护每个 key 的最新版本，避免冷 key 被误删。事务支持 compare + success/failure 分支的原子执行；租约使用 Snowflake 生成全局唯一 LeaseID；Watch 用 Trie 替代 Map 遍历，把前缀匹配从 **O(N)** 降到 **O(L)**。

在 10,000 个前缀订阅下，单次匹配从 Map 的 **88.75 µs** 降到 Trie 的 **214.8 ns**，提升 **413.2 倍**，且 `0 B/op`、`0 allocs/op`，不会给 Apply 循环引入 GC 压力。SDK 还基于“租约 + Txn CAS”封装了分布式锁，可直接用于选主、任务互斥等场景。

### 4. 可验证的正确性：幂等重试 + unknown-result + Porcupine

客户端为每个逻辑写生成稳定的 `client_request_id`，重试时复用；状态机维护上限 **10,000 条**的 LRU 幂等表，并随快照持久化，因此 Leader 切换后的重试不会产生重复写。超时的写被标记为 `unknown`，不进入交给 Porcupine 的成功历史，避免把结果未知误判为失败。

在 4 个并发客户端、8 个 key、10,000 条 put/get 混合历史上，Porcupine 线性化检查耗时 **49 ms**，判定 **Ok**；另有 5 条安全不变量（C-01 / C-06 / L-03 / L-05 / S-03/C-05）作为故障场景的自动判定器，而不是靠人工看日志。

### 5. 可复现的工程验证：故障注入 + 真进程崩溃 + 压测 + CI/CD

测试目标不止于跑通：3 节点进程内 harness 支持按 `(from, to)` 定向断链、停节点和分区恢复；quiesce 屏障等待状态机稳定后再比较逻辑摘要；失败时保留 seed、节点状态、事件日志和数据目录，并打印一条可重跑命令。另有明文 TCP + 真 Server 的全栈回环、真实二进制 `SIGKILL` 崩溃恢复，以及 ghz 压测与 Prometheus/Grafana 观测。

故障套件 **16/16 PASS / 50.268 s**；全栈回环 **4/4 / 1.93 s**；gRPC 压测 **250,000 请求 / 100% 成功**；CI 分为 `build-and-test`、`fault-consistency`、`process-crash-recovery`、`docker-image` 四个 job，失败自动上传现场，成功构建并推送 GHCR 镜像。

---

## 架构设计 (Architecture)

mini-etcd 采用经典的分层结构：**客户端 SDK / gRPC 接入层 → Raft 共识层 → 状态机层 → 持久化层**。gRPC 是当前唯一对外入口；早期 `internal/httpapi` 已标记 `Deprecated`，`main` 不再启动它，HTTP/JSON API 计划在拓展方向中通过 gRPC Gateway 重新引入。

```mermaid
flowchart LR
    subgraph Client["客户端"]
        SDK["pkg/client SDK<br/>mTLS · 重试 · 分布式锁"]
        CLI["grpcurl / 业务服务"]
    end

    subgraph Access["接入层"]
        G["gRPC API<br/>KV / Watch / Lease / Cluster"]
    end

    subgraph Consensus["共识层"]
        F["Follower → Leader 转发<br/>x-mini-etcd-forwarded 防环路"]
        R["RaftNode<br/>etcd-io/raft v3"]
        RI["ReadIndex 批量屏障"]
    end

    subgraph State["状态机层"]
        A["Applier<br/>幂等表 · 成员表"]
        M["MVCC<br/>版本 · Txn · Lease"]
        T["Watch Trie<br/>O(L) 前缀匹配"]
    end

    subgraph Persist["持久化层"]
        W[("WAL<br/>64 MB 分段")]
        S[("Snapshot")]
        B[("bbolt<br/>NoSync + 批量刷盘")]
    end

    SDK -->|mTLS| G
    CLI -->|mTLS| G
    G -->|写请求| F
    F --> R
    G -->|读请求| RI
    RI --> R
    R -->|追加日志| W
    R -->|提交| A
    A --> M
    M --> B
    A --> T
    T -->|Watch 事件流| G
    R -->|创建快照| S
    A -->|状态机快照| S
    W -.->|重启重放| A
    S -.->|恢复| R
```

**一次写请求**：SDK → gRPC → 非 Leader 节点转发 → Leader 提议 → Raft 复制到多数派 → 提交 → Applier 应用 → MVCC 写入 bbolt → 返回客户端。

**一次读请求**：gRPC → ReadIndex 确认 Leader 并获取安全读索引 → 等待本地状态机追平 → 从本地 MVCC 读取。读请求不产生 Raft 日志，因此 Follower 也能承接线性一致读。

**Watch**：Applier 应用变更后产生事件，Watch Trie 按前缀匹配订阅者，再通过 gRPC server-stream 推送。慢消费者有缓冲上限，语义边界见[已知边界](#已知边界-known-limitations)。

**快照与恢复**：已应用日志超过阈值后创建快照并压缩 WAL；重启时先加载快照，再从 WAL 重放剩余日志。成员表随状态机快照一起复制，因此日志被压缩后仍能恢复动态成员的地址。

### 参考架构图

![etcd 官方 raftexample 架构图（参考）](images/etcd-architecture.png)

> 上图参考自 etcd 官方 **raftexample** 的架构图，用于对照 “raft server / raftNode / WAL / snapshot / kvStorage” 的经典分层，**并非本项目的实际实现**。本项目的实际架构与数据流以上方 Mermaid 图为准。

---

## 快速上手 (Quick Start)

### 环境要求

| 依赖 | 版本 / 说明 |
| --- | --- |
| Go | 1.26.3（与 `go.mod` 一致） |
| Docker + Docker Compose | 推荐方式，集群与监控一键启动 |
| OpenSSL | 首次启动前生成 mTLS 测试证书 |
| grpcurl / ghz | 可选，用于手工调试与压测 |

### 方式一：Docker Compose（推荐）

证书不随仓库提交，首次启动必须先执行 `./generate_certs.sh`：

```bash
git clone https://github.com/BrainWen1/mini-etcd.git
cd mini-etcd

./generate_certs.sh
docker compose up -d --build
docker compose ps
```

启动后默认端口：

| 组件 | 端口 |
| --- | --- |
| gRPC API（Node 1/2/3） | `10001 / 10002 / 10003` |
| Raft 节点间通信 | `8001 / 8002 / 8003` |
| Prometheus metrics | `2113 / 2114 / 2115` |
| Prometheus | `9090` |
| Grafana | `3000`（默认 `admin / admin`） |

用 grpcurl 做一次读写验证：

```bash
# 写入
grpcurl -cacert certs/ca.crt -cert certs/node1.crt -key certs/node1.key \
  -d '{"key":"hello","value":"world"}' \
  127.0.0.1:10001 minietcd.v1.KV/Put

# 读取
grpcurl -cacert certs/ca.crt -cert certs/node1.crt -key certs/node1.key \
  -d '{"key":"hello"}' \
  127.0.0.1:10001 minietcd.v1.KV/Get
```

停止集群：

```bash
docker compose down       # 停止容器，保留数据卷
docker compose down -v    # 连同数据卷一起删除，得到全新集群
```

### 方式二：单机三进程 `go run`

先停掉 Compose，避免端口冲突；证书同样需要先生成：

```bash
docker compose stop
./generate_certs.sh

# 三个终端，均在仓库根目录执行
go run ./cmd/mini-etcd -id 1
go run ./cmd/mini-etcd -id 2
go run ./cmd/mini-etcd -id 3
```

默认三节点拓扑的 quorum 是 2，**至少启动两个节点才会选出 Leader**。只启动一个节点时，`Put` 返回 `no leader elected yet`、`Get` 超时，这是 Raft quorum 的固有行为，不是故障。

### 多机部署要点

三台机器各跑一个节点时，`-raft-addr` / `-grpc-addr` 要使用其他节点可达的局域网 IP，三台机器的 `-peers` / `-grpc-peers` 必须完全一致；证书 SAN 需要覆盖所有节点 IP：

```bash
LAN_IP=192.168.1.11 \
EXTRA_SAN="IP:192.168.1.12,IP:192.168.1.13" \
./generate_certs.sh

go run ./cmd/mini-etcd -id 1 \
  -raft-addr 192.168.1.11:8001 \
  -grpc-addr 192.168.1.11:10001 \
  -peers "1=192.168.1.11:8001,2=192.168.1.12:8002,3=192.168.1.13:8003" \
  -grpc-peers "1=192.168.1.11:10001,2=192.168.1.12:10002,3=192.168.1.13:10003"
```

完整的监听地址 / 通告地址、证书 SAN、防火墙与常见错误对照，见 [how-to-use.md](how-to-use.md)。

### Go SDK 极简示例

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
			"127.0.0.1:10001",
			"127.0.0.1:10002",
			"127.0.0.1:10003",
		},
        // 确保已运行过 ./generate_certs.sh 生成证书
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
	fmt.Println("hello =", v) // hello = world
}
```

SDK 默认按轮询选择节点，仅在 `codes.Unavailable` 时换节点重试；写请求会携带唯一 `request_id`，由服务端状态机做幂等去重。SDK 默认要求 mTLS，只有 bufconn 测试或完全受信网络才使用 `client.WithInsecure()` 显式降级。

---

## 工程验证 (Testing & Benchmarking)

项目包含 32 个测试文件、107 个 `Test` 函数，覆盖单元测试、进程内故障注入、全栈回环、真实进程崩溃恢复、Porcupine 线性一致性、gRPC 压测与 Trie 基准。下表只保留结论级数据，完整方法、环境、边界与复现命令均链接到详细报告。

| 验证维度 | 方法 | 关键结果 | 详细报告 |
| --- | --- | --- | --- |
| 故障注入与安全不变量 | 3 节点进程内 harness；停 Follower / 杀 Leader / 隔离少数派 / 分区恢复；quiesce 后比较状态摘要 | **16/16 PASS，50.268 s**，固定 `seed=12345` | [testing-report.md](docs/testing-report.md) |
| 线性一致性 | Porcupine；4 客户端 × 2,500 ops，8 个 key，put/get 混合，读走 ReadIndex | **10,000 ops**，检查 **49 ms**，判定 **Ok** | [testing-report.md](docs/testing-report.md) |
| 真实进程崩溃恢复 | 3 个真实二进制；`SIGKILL` Leader；同目录重启，仅传 `-id` / `-data-dir` | 单次 **8.44 s**；`-count=3` **25.914 s** 全 PASS | [testing-report.md](docs/testing-report.md) |
| 快照追赶 | 停 follower → leader 写 1,300 条并压缩日志 → 重启 follower 安装快照 | `SnapshotIndex` 3 → **1203**，追平后三节点摘要一致，**9.66 s** | [testing-report.md](docs/testing-report.md) |
| 全栈回环 | 明文 TCP + 真 `Server`；Put / Get / Txn / Watch；跨节点 ReadIndex | **4/4 PASS，1.93 s**；CAS 唯一赢家；Leader 切换后幂等重试 | [testing-report.md](docs/testing-report.md) |
| gRPC 压测 | ghz；纯写 50k、纯读 100k、2:8 混合 100k | **250,000 请求 / 100% 成功**；读 **21,106 QPS**、写 **679 QPS**；混合 **3,164.56 QPS** | [stress_test/report.md](docs/benchmarks/stress_test/report.md) |
| Watch 前缀匹配 | Go benchmark + benchstat，1 万前缀订阅 | Map **88.75 µs** → Trie **214.8 ns**，**413.2×**，`0 allocs/op` | [trie/report.md](docs/benchmarks/trie/report.md) |
| CI 门禁 | GitHub Actions：构建/单测/E2E、故障一致性、真实进程恢复、镜像构建 | 4 个 job；失败上传现场；main 分支推送 GHCR | [ci.yml](.github/workflows/ci.yml) |

**压测期间 Grafana 监控：**

![压测期间 Grafana 监控](docs/benchmarks/stress_test/2026-12-04_20-34-17_Grafana_Dashboard.png)

> 看板覆盖 Raft State、commit/applied index、CPU、GC、网络与 goroutine 曲线；截图与逐面板解读见 [stress_test/report.md](docs/benchmarks/stress_test/report.md)。

### 复现入口

```bash
# 单元测试（CI 中额外以 -race 运行）
make test

# 故障注入 + 5 条安全不变量（默认 seed=12345）
make test-fault

# Porcupine 线性一致性（1 万条历史）
make test-linearizability

# 明文 TCP + 真 Server 全栈回环
make test-fullstack

# 真实进程 SIGKILL 崩溃恢复（process 构建标签）
make test-process

# ghz 压测：纯写 / 纯读 / 2:8 混合
./scripts/stress_put.sh
./scripts/stress_get.sh
./scripts/stress_mixed.sh
```

### 数据口径说明

- 压测环境为**Ubuntu 虚拟机单机 4 vCPU、7.7 GiB 内存**，3 个服务端容器、Prometheus、Grafana 与 ghz 客户端共享资源；数据应理解为该硬件条件下的**保守基线**，不是多机部署上限，实际性能肯定比这里的高的多。
- ghz 延迟包含客户端排队时间；纯写 `100 并发 / 679 QPS ≈ 147 ms` 与实测平均延迟基本吻合，不能直接当作服务端单请求处理耗时。
- 故障套件、Porcupine、SIGKILL 的耗时均来自本机 `-race` 运行；固定 seed 后场景与客户端操作序列可重复，失败现场保留在 `test_logs/fault-artifacts/`。
- 测试证明的是**最小闭环**：进程内 3 节点、定向断链/停节点、多数派可用性、5 条安全断言、最终状态收敛、健康集群上的 1 万条线性一致历史，以及单次真实进程 `SIGKILL` 恢复。未覆盖的边界在[已知边界](#已知边界-known-limitations)中逐条说明。

---

## 文档索引 (Documentation)

| 文档 | 内容 |
| --- | --- |
| [how-to-use.md](how-to-use.md) | 单机 / Docker Compose / 多机部署、mTLS 证书与 SAN、grpcurl 与 SDK 用法、常见错误对照、生产证书信任边界 |
| [docs/testing-report.md](docs/testing-report.md) | 故障注入与一致性测试总报告：场景 × 不变量、耗时、seed、Porcupine、快照追赶、全栈回环、真实进程崩溃恢复、失败留证与复现 |
| [docs/fault-injection.md](docs/fault-injection.md) | 故障模型、I0–I4 五层注入点、harness 设计、观测与判定、场景矩阵、flaky 处理与 CI 策略 |
| [docs/consistency-invariants.md](docs/consistency-invariants.md) | C / S / L / D 四层不变量清单、判定器分类、最小必测集合、观测缺口与故障测试标准流程 |
| [docs/benchmarks/trie/report.md](docs/benchmarks/trie/report.md) | Watch 前缀匹配优化：Map vs Trie 的 benchstat 对比、内存分配与尾延迟分析 |
| [docs/benchmarks/stress_test/report.md](docs/benchmarks/stress_test/report.md) | ghz 压测报告：纯写 / 纯读 / 2:8 混合的 QPS、分位延迟、Grafana 面板解读、参数调优与局限性 |

---

## 已知边界 (Known Limitations)

| 边界 | 说明 |
| --- | --- |
| **故障模型未覆盖 TCP 代理层** | 已覆盖进程内定向断链、停节点、分区恢复和真实进程 `SIGKILL`；尚未覆盖延迟、单向分区、重复 / 乱序等 TCP 代理层故障。 |
| **崩溃窗口仍是 T4-lite** | 只覆盖单次 `SIGKILL` Leader 和普通数据规模；快照落盘 / WAL 截断窗口内崩溃、`fsync` 失败、掉电、全集群崩溃、滚动重启尚未覆盖。 |
| **故障期间历史未做全量线性化** | Porcupine 主用例运行在健康集群上；超时写记为 `unknown` 并排除在成功历史之外，因此不是“故障期间完整客户端历史”的线性一致性证明。 |
| **Watch 允许慢消费者丢事件** | 每个订阅缓冲 100 条，慢消费者满即丢；只承诺已送达事件有序，不承诺零丢失。 |
| **租约到期是有界最终一致** | 不保证 TTL 到期瞬间所有节点同时删除绑定 key；测试只断言“有界时间内最终回收”。 |
| **mTLS 只认证不授权** | 服务端校验证书链，但不检查 CN/SAN，也没有 RBAC；peer 与 client 平面共用证书 / CA，测试环境三节点共用一张证书，metrics 端口仍为明文。 |
| **性能口径有限** | 单机共享 4 vCPU、单一热 key、22 B value、每个场景单一并发档位；未做多机、多 key、大 value、`-c` 扫描与故障期间 P99。 |
| **缺少浸泡与故障期成员变更** | 未做 30 分钟随机故障 + 持续负载的 soak test，也未覆盖故障期间的成员变更、长分区追赶等深水区。 |

> 这些边界不影响当前功能演示与测试结论的有效性，但决定了它**不是生产级高可用系统**。README 与测试报告中的结论均按上述范围表述，不把“最小闭环通过”夸大为“任意时刻崩溃一致”。

---

## 拓展方向 (Future Work)

1. **HTTP/JSON API**：引入 gRPC Gateway，把现有 gRPC 接口映射为 REST 风格 API，替换已标记 `Deprecated` 的 `internal/httpapi`，降低非 Go 客户端的接入成本。
2. **MVCC GC 并发化**：把当前“定时全量压缩”演进为分段 / 增量回收与更细粒度的版本索引，减少热 key、长事务和大历史版本下的压缩停顿。
3. **更真实的故障注入**：接入 TCP 故障代理或 toxiproxy，覆盖延迟、单向分区、重复 / 乱序；补充容器 `pause`、`network disconnect`、`tc netem` 等网络命名空间故障。
4. **存储 failpoint + nightly soak**：在 `SaveSnapshot` / `Truncate` 窗口注入 `kill -9`、`fsync` 失败与 WAL 篡改；增加 30 分钟随机故障 + 持续负载的浸泡测试，采样 goroutine / fd 泄漏。
5. **安全加固**：一节点一证、一客户端一证，拆分 peer 与 client 两套 CA，增加基于客户端证书身份的 RBAC、证书热轮换与 metrics 认证。
6. **性能与可测试性**：补充多 key、大 value、多并发档位的吞吐-延迟曲线与故障期间 P99；把 `NewServer` 改为接受 `Transport` / `Storage` 接口，解锁更多进程内全栈测试场景。

> 多地域部署、Learner 节点、Joint Consensus 等超出当前实现与测试范围，暂不列入近期路线图。

---

## 致谢

mini-etcd 的共识层依赖 [etcd-io/raft](https://github.com/etcd-io/raft)，存储层依赖 [bbolt](https://github.com/etcd-io/bbolt)，线性一致性检查使用 [Porcupine](https://github.com/anishathalye/porcupine)，压测与观测使用 [ghz](https://github.com/bojand/ghz)、[Prometheus](https://prometheus.io/) 与 [Grafana](https://grafana.com/)。架构分层参考了 etcd 官方 raftexample 的设计。

项目仍在持续演进，欢迎通过 Issue 讨论设计取舍、测试场景与性能优化。
