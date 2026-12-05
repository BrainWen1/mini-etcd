# mini-etcd 故障注入与一致性测试执行指南

> 配套文档：[consistency-invariants.md](./consistency-invariants.md)。那份文档回答“应该断言什么”，这份回答“怎么把系统弄坏、在哪一层弄坏、怎么观察、什么时候判失败”。
>
> 本文假设读者已经了解 Raft 的基本概念（leader、term、log、commit、apply、quorum），不再复述这些基础知识。文中的 Go 片段是 harness 的结构示意，不是可直接编译的完整实现。

---

## 0. 先记住三件事

1. **先有观测，再有注入。** 没有稳定的状态快照（applied index、成员表、状态机摘要）时，故障测试只能看到“请求失败了”，无法判断是安全性问题还是正常的不可用。
2. **故障必须可撤销、可恢复。** 每个注入点都要有对应的“恢复”动作；测试结束必须能把节点重新拉起来并验证收敛，否则你测的只是一次性崩溃。
3. **安全性和活性分开判。** 少数派不能提交、请求超时、节点追不上，都是**正确行为**；只有“不该成功却成功”“已提交却丢失”“两个 leader 同时提交”才是安全性问题。

---

## 1. 故障模型：先定义“坏”是什么意思

“节点宕机”在不同测试里可能是完全不同的故障，对 Raft 的影响也不同。写测试前先把术语固定下来：

| 故障 | 精确定义 | 在 mini-etcd 中的表现 | 主要验证 |
|---|---|---|---|
| crash-stop | 进程退出，不再重启 | 节点从集群中永久消失 | 多数派是否仍可用；是否假成功 |
| crash-recovery | 进程退出，之后从磁盘重启 | 类似 `kill -9` 后重新拉起 | 已确认写入是否存活；日志/快照是否可恢复 |
| pause | 进程还在，但停止调度 | `SIGSTOP` / `docker pause`；TCP 连接还在，但不读不写 | follower 是否超时选举；恢复后旧 leader 是否退位 |
| slow | 进程能跑，但 CPU/磁盘/网络很慢 | 处理变慢、心跳延迟、fsync 变慢 | 活性边界；是否会误判下线 |
| 对称分区 | 两个方向的消息都断 | A 收不到 B，B 也收不到 A | 多数派提交；少数派不假成功 |
| 非对称分区 | 只有一个方向断 | A→B 丢失，B→A 正常 | 最容易暴露“单向假设”的 bug；只断言安全性 |
| 消息丢弃 | 单条消息随机丢失 | `MemoryNetwork`/`TCPTransport` 队列满时本来就会丢 | 重试与最终收敛 |
| 消息重复/乱序 | 同一条消息出现多次或顺序颠倒 | 代理层复制/延迟；Raft 本身容忍 | 幂等、日志匹配 |
| 磁盘 I/O 错误 | fsync/write 返回错误 | `WAL.Save` 返回错误，`Run` 中 `log.Fatalf` | 已确认的写入不丢；未确认的结果未知；进程按 crash 处理 |
| 磁盘损坏 | 文件内容被篡改/截断 | WAL 记录校验失败、快照文件不完整 | 启动时能否拒绝或修复 |
| 时钟偏移 | 节点本地时间不一致 | lease 剩余时间、过期扫描时点不同 | 只能验证文档承诺的语义，不能要求精确到期 |
| 资源耗尽 | goroutine/fd/内存/队列打满 | 发送队列满、收件箱满、连接建立失败 | 是否泄漏；降级是否安全 |

几个容易混淆的点：

- **`SIGTERM` 不是崩溃。** `cmd/mini-etcd/main.go` 收到 `SIGTERM` 会走优雅退出（先停 gRPC，再停 Raft）。要测崩溃必须用 `SIGKILL`，或者直接 `os.Exit`。
- **分区不是“节点挂了”。** 被分区的节点进程还活着，可能仍然对外提供 gRPC；它必须通过 ReadIndex 失败来拒绝读，而不是返回本地旧数据。
- **网络本来就是有损的。** [memory_network.go](../internal/transport/memory_network.go#L42) 在收件箱满时静默丢弃；[tcp_transport.go](../internal/transport/tcp_transport.go#L179) 在发送队列满时也丢弃。故障注入只是把“偶发”变成“可控、可重复”。

---

## 2. 五层注入点

mini-etcd 可以在五个层次被弄坏。下面用 **I0–I4** 表示“注入层”；第 4 节的 **T1–T5** 表示“测试层”，两者不是一回事。注入层越低，速度越快、越确定；越高，越接近真实部署，但越慢、越容易 flaky。

| 层 | 注入位置 | 能模拟 | 不能模拟 | 速度/确定性 | 适合 |
|---|---|---|---|---|---|
| I0 | `raftnode.Transport` 实现 | 选举、复制、分区、丢包、重复、leader 停止 | TCP/TLS/gRPC、进程崩溃、磁盘错误 | 毫秒级，高 | 共识逻辑、回归测试 |
| I1 | 节点之间的 TCP 代理 | 真实 TCP 重连、延迟、断链、单向分区 | 磁盘、进程信号 | 秒级，中高 | 协议时序、全栈语义 |
| I2 | 进程信号 | `kill -9`、暂停、恢复 | 精细的网络方向控制 | 秒级，中 | 真实启动/恢复路径 |
| I3 | 容器/网络命名空间 | 容器暂停、断网、资源限制 | 进程内状态 | 十秒级，低 | 部署形态验证 |
| I4 | 存储包装器 | fsync 失败、短写、截断、损坏 | 网络行为 | 取决于实现 | 崩溃恢复、持久化 |

### 2.1 I0：进程内 Transport 垫片

[raftnode.Transport](../internal/raftnode/node.go#L22) 是一个很小的接口：

```go
type Transport interface {
    Send(msgs []raftpb.Message)
    Recv() <-chan raftpb.Message
    Close()
    AddPeer(id uint64, addr string)
    RemovePeer(id uint64)
}
```

[transport.MemoryTransport](../internal/transport/memory.go#L7) 已经实现了它，并且 `NewRaftNode` 只依赖接口，所以可以在测试里包一层：

```go
type faultTransport struct {
    *transport.MemoryTransport
    links *linkPolicy // 记录 (from,to) 方向的丢包/延迟/重复策略
}

func (f *faultTransport) Send(msgs []raftpb.Message) {
    out := make([]raftpb.Message, 0, len(msgs))
    for _, m := range msgs {
        r := f.links.lookup(m.From, m.To)
        if r.drop {
            continue
        }
        out = append(out, m)
        if r.duplicate {
            out = append(out, m)
        }
    }
    f.MemoryTransport.Send(out)
}
```

这一层最适合做**每天跑几百次**的回归测试：

- leader 停止/重启；
- 1/3、2/3 节点隔离；
- 单向丢包；
- 随机丢包、重复、乱序；
- 选举风暴、反复切主。

限制也要清楚：

- 没有 TCP，测不到连接建立、重连冷却、TLS、gRPC 序列化；
- `MemoryNetwork` 的收件箱只有 1000 的缓冲，高写入速率下会自然丢包；
- `NewRaftNode`/`Run` 在存储或应用失败时会 `log.Fatalf`，进程内注入磁盘错误会直接杀死测试进程；
- `server.NewServer` 只接受 `*transport.TCPTransport`，所以 I0 只能测到 `raftnode`/`applier` 层，不能直接构造完整的 `Server`。

### 2.2 I1：TCP 代理

在节点之间放一个 TCP 代理，可以保留真实的 TCP 行为，同时精确控制每条链路。推荐的拓扑是**每个节点一个入口代理，所有节点共享同一张 peers 表**：

```
node i ──dial──▶ proxy_j : A_j ──forward──▶ node j : L_j
```

- 节点 `j` 真实监听 `L_j`；它的 `cfg.ListenAddr` 必须设成 `L_j`，不能照抄 `cfg.Peers[j]`；
- 代理 `j` 监听 `A_j`，把连接转发到 `L_j`；
- 所有节点的 `cfg.Peers` 都写成 `id -> A_id`，保证 Bootstrap 产生的初始配置日志在各节点完全一致。

Raft 的 TCP 帧格式是 `[4 字节大端长度][raftpb.Message protobuf]`（见 [tcp_transport.go](../internal/transport/tcp_transport.go#L130)）。代理可以在连接建立后读取第一帧，反序列化出 `Message.From`，从而知道这条连接属于哪个源节点；之后按 `(from, to)` 方向矩阵决定转发、丢弃、延迟或复制。

```text
accept(conn)
  first := readFrame(conn)     // 解析出 from
  policy := links.get(from, to)
  if policy == cut { close(conn); return }
  writeFrame(upstream, first)
  loop:
    frame := readFrame(conn)
    if policy == drop { continue }
    if policy == delay { sleep(d); }
    writeFrame(upstream, frame)
    if policy == duplicate { writeFrame(upstream, frame) }
```

注意：

- **对称分区**只需要关闭/拒绝某个节点的所有入站连接；
- **单向分区**必须按 `(from,to)` 判断，不能只看“哪个节点被隔离”；
- 如果启用了 mTLS，代理无法解析首帧，此时只能做连接级故障（断开/延迟），字节级故障要在明文测试环境里做；
- 断开连接是一个“粗粒度但真实”的故障：[tcp_transport.go](../internal/transport/tcp_transport.go#L27) 的重连冷却默认是 1 秒，[dialTimeout](../internal/transport/tcp_transport.go#L25) 是 500 毫秒。测试里等待重连的时间不能只留几百毫秒。
- `TCPTransport` 的单次写超时是 1 秒（[writeTimeout](../internal/transport/tcp_transport.go#L26)）。如果代理**停止读取**、让发送端 socket 缓冲区填满，写操作会在 1 秒后超时并断链；如果代理**先读走再延迟转发**，发送端不会超时，只是消息晚到。两种“延迟”的语义不同，测试时要明确用哪一种。

### 2.3 I2：进程信号

这一层测的是 `main` 的真实路径：参数解析、目录创建、WAL/快照恢复、gRPC 启动、优雅退出。

| 动作 | 命令 | 语义 |
|---|---|---|
| 崩溃 | `kill -9 <pid>` | crash-recovery 的“崩溃”部分 |
| 停止 | `kill -STOP <pid>` | 暂停，进程仍占着内存和 socket |
| 恢复 | `kill -CONT <pid>` | 从暂停中恢复 |
| 优雅退出 | `kill -TERM <pid>` | 不是崩溃，不能用来验证持久化 |
| 容器暂停 | `docker pause <name>` | 与 `SIGSTOP` 类似 |
| 容器断网 | `docker network disconnect <net> <name>` | 对称分区 |
| 容器限速 | `tc qdisc add ... netem delay ...` | 延迟/丢包，需要权限 |

进程级测试的代价是慢和 flaky，所以只保留少量“必须走真实进程才能验证”的场景：崩溃恢复、TLS、gRPC 转发、`log.Fatalf` 路径。

### 2.4 I3：容器与网络命名空间

Docker Compose 已经提供了三节点拓扑，见 [docker-compose.yml](../docker-compose.yml)。可以在其基础上做：

- `docker compose pause minietcd-2` / `unpause`；
- `docker network disconnect minietcd-net minietcd-2` / `connect`；
- `docker kill --signal=SIGKILL minietcd-1`；
- 用 `tc netem` 在容器内注入延迟和丢包（需要 `NET_ADMIN`）；
- 资源压力：`stress-ng --cpu 4 --vm 1`、`ulimit -n 64`，或 Docker 的 `--memory`/`--cpus` 限制。

这层更适合**演示和验收**，不适合作为每次 PR 的快速门禁。

### 2.5 I4：存储包装器

[raftnode.Storage](../internal/raftnode/node.go#L31) 是接口，`NewRaftNode` 接受它，因此可以在测试里包一层，在 `Save`、`SaveSnapshot`、`Truncate`、`Compact` 上注入故障：

| 注入点 | 模拟 | 期望 |
|---|---|---|
| `Save` 返回 fsync 错误 | 磁盘写失败 | 进程按 crash 处理；已确认的写入不丢，这次未确认的写入结果未知 |
| `Save` 变慢 | 慢磁盘 | 心跳/提交变慢，但不应破坏安全性 |
| `SaveSnapshot` 在 rename 前失败 | 快照写了一半 | 重启后旧快照/WAL 仍可用 |
| `SaveSnapshot` 在 rename 后、目录 sync 前失败 | 快照文件已出现但未持久 | 重启后要么看到完整新快照，要么看到旧快照 |
| `Truncate` 删除部分分段 | 截断过程中崩溃 | 快照 + 剩余 WAL 必须能恢复 |
| 手工截断/篡改 WAL 最后一条记录 | 掉电时的半条记录 | 启动时校验失败并安全停止或修复 |

注入方式，从易到难：

1. **文件系统层**：把数据目录放到小容量 `tmpfs`，写满制造 `ENOSPC`；或临时 `chmod -w` 制造 `EACCES`。这类故障更像“写不进去”，不是精确的 fsync 失败。
2. **`LD_PRELOAD`**：拦截 `fsync`/`fdatasync`，按环境变量返回 `EIO`。只对子进程生效，不需要改生产代码。
3. **测试构建的 failpoint**：在 `WAL.Save`、`SaveSnapshot` 的 fsync/rename 前后加 `//go:build failpoint` 钩子。最精确，但要改代码。
4. **文件篡改**：进程崩溃后手工截断/改写 `.wal` 或 `.snap` 文件，验证启动时的校验和恢复策略。
5. **随机时点 kill**：在快照/截断窗口内反复 `kill -9`，通过日志确认是否命中；不如 failpoint 确定，但不需要改代码。

关键限制：`WAL.Save`、`Applier.Apply`、`ForceSync` 的错误最终会走到 `Run`/`NewRaftNode` 里的 `log.Fatalf`（例如 [loop.go](../internal/raftnode/loop.go#L126)、[node.go](../internal/raftnode/node.go#L179)）。**进程内测试不要指望捕获这种错误**；要验证崩溃恢复，请把注入逻辑放进子进程，或者只在子进程里启用“返回错误”的故障模式。注意 `CreateSnapshot`/`SaveSnapshot` 失败在当前实现里只记日志、不终止进程（[loop.go](../internal/raftnode/loop.go#L261)），这条降级路径也值得单独验证。

---

## 3. 现有代码的可注入性评估

| 能力 | 现状 | 对测试的影响 | 建议 |
|---|---|---|---|
| Raft 传输接口 | `raftnode.Transport`，依赖注入 | 很好，I0 可直接替换 | 保持 |
| 内存传输 | `MemoryTransport` 已实现接口 | 但 `MemoryNetwork` 没有过滤钩子 | 测试里包一层 `faultTransport` |
| Raft 存储接口 | `raftnode.Storage` | I0 可包装 WAL | 保持 |
| 完整 Server 构造 | `NewServer` 接受 `*storage.WAL`、`*transport.TCPTransport` | 无法在进程内用内存网络构造完整 Server | 用回环 TCP，或后续改成接口 |
| 存储错误处理 | `log.Fatalf` | 进程内注入磁盘错误会杀掉测试 | 磁盘故障用子进程 |
| 快照阈值 | `Config.SnapshotThreshold`，默认 `config.DefaultSnapshotThreshold = 10000` | 测试可以调小阈值，几百条写入触发快照 | 已配置化；日志压缩仍保留最近 `CompactRetainCount`（1000）条 |
| Tick 间隔 | `Config.TickInterval` 可配置 | 测试可加速选举 | 直接用 |
| TLS | 三个证书路径为空时明文 | 测试可关闭 mTLS | 直接用 |
| 观测接口 | `GetLeaderID`、`Membership`、`GetConsistentIndex`、MVCC 读接口 | 能看状态，但看不到 term/commitIndex/日志摘要 | 增加测试专用状态接口 |
| 指标端口 | `2112 + id` 固定 | 并行进程测试会冲突 | 进程测试串行，或改为可配置 |
| 启动等待 | `main` 里固定 `time.Sleep(2 * time.Second)` | 进程测试启动慢 | 轮询就绪，不要照抄 sleep |

**可以立刻开始、不需要改生产代码的路径**：

1. I0：用 `MemoryTransport` + `faultTransport` 构造 `RaftNode`；
2. I1：用回环 TCP + 明文证书构造完整 `Server`；
3. I2：直接跑 `cmd/mini-etcd`，用信号注入。

**建议的后续小改造**（不是开始测试的前置条件）：

1. 让 `NewServer` 接受 `raftnode.Transport` / `raftnode.Storage` 接口，解锁进程内完整 Server；
2. ~~把 `snapshotThreshold` 放进 `Config`~~（已完成：`Config.SnapshotThreshold`）；
3. 给 `WAL` 增加可注入的 `Sync` 函数，便于做进程内慢盘/fsync 失败；
4. 增加测试专用的 `Status()`（term、state、commitIndex、appliedIndex、lastIndex）；
5. 给 `MemoryNetwork` 增加可选的 `Filter(from, to, msg)` 钩子，省掉测试包装器。

---

## 4. 测试分层

| 层 | 形态 | 典型内容 | 单次耗时 | flaky 风险 | CI 频率 |
|---|---|---|---|---|---|
| T1 确定性 | 脚本化 `raft.Ready` | 重放、快照、截断、幂等 | < 1s | 极低 | 每次 PR |
| T2 进程内集群 | 真 Raft + 内存网络 | 选举、复制、分区、切主 | 1–10s | 低 | 每次 PR |
| T3 全栈回环 | 真 Raft + TCP + Server | 线性一致读、Txn、Watch、租约 | 5–30s | 中 | 每次 PR 或 nightly |
| T4 真实进程/容器 | 三个二进制/容器 | 崩溃恢复、TLS、gRPC 转发 | 1–5min | 高 | nightly/手动 |
| T5 浸泡 | 随机故障 + 持续负载 | 泄漏、长时间收敛、随机组合 | 30min+ | 高 | 每周/发布前 |

原则：**能在 T2 证明的，不要放到 T4；必须验证真实进程行为的，不要硬塞进 T2。** T4 只保留少量“只有真实进程才会暴露”的用例。

---

## 5. Harness 设计

### 5.1 I0：三节点 RaftNode 集群

每个节点需要独立的 WAL、backend、MVCC 和 Applier；共享一个 `MemoryNetwork`。

```go
type testNode struct {
    rn   *raftnode.RaftNode
    ap   *apply.Applier
    kv   *mvcc.MVCC
    w    *storage.WAL
    be   *backend.Backend
    stop chan struct{}
    done chan struct{}
}

func startNode(t *testing.T, id uint64, cfg config.Config, net *transport.MemoryNetwork, dir string) *testNode {
    t.Helper()

    w, err := storage.OpenWAL(filepath.Join(dir, "wal"), filepath.Join(dir, "snap"))
    if err != nil { t.Fatal(err) }
    be, err := backend.NewBackend(filepath.Join(dir, "backend"))
    if err != nil { t.Fatal(err) }
    kv := mvcc.NewMVCC(be)
    ap := apply.NewApplier(kv)

    // 重启路径必须和 main.go 一致：先恢复幂等表，再按需应用快照。
    snap, err := w.LoadSnapshot()
    if err != nil { t.Fatal(err) }
    backendIndex, err := kv.GetConsistentIndex()
    if err != nil { t.Fatal(err) }
    if snap != nil && len(snap.Data) > 0 {
        if err := ap.RestoreIdempotentFromSnapshot(snap.Data); err != nil { t.Fatal(err) }
    }
    if snap != nil && len(snap.Data) > 0 && snap.Metadata.Index > backendIndex {
        if err := ap.ApplySnapshot(*snap); err != nil { t.Fatal(err) }
    }

    ft := newFaultTransport(id, net)
    rn := raftnode.NewRaftNode(cfg, w, ft, ap)

    n := &testNode{rn: rn, ap: ap, kv: kv, w: w, be: be, stop: make(chan struct{}), done: make(chan struct{})}
    go func() {
        rn.Run(n.stop, cfg.TickInterval)
        close(n.done)
    }()
    return n
}
```

> `newFaultTransport` 只是把 `transport.NewMemoryTransport(id, net)` 和一个 `linkPolicy` 组合起来，具体实现见 5.3。

几个必须注意的点：

- **所有节点的 `cfg.Peers` 必须完全一致**，包括地址字符串。Bootstrap 会按节点 ID 升序生成初始配置日志，地址不同会让同一下标上的日志内容不同，直接破坏 C-03。
- **内容一致不等于共享同一个 map**：每个节点要 `maps.Clone` 一份。`TCPTransport.AddPeer/RemovePeer` 会在运行时修改 `cfg.Peers`，多个节点共享同一个 map 会产生并发写。
- **重启要先恢复快照/幂等表**，顺序与 [main.go](../cmd/mini-etcd/main.go#L122) 一致；否则会重复应用或丢失幂等键。
- 每个节点用独立的 `t.TempDir()`，不要在测试之间复用目录。
- 关闭顺序：`close(stop)` → 等 `done` → `ft.Close()` → `w.Close()` → `kv.Close()` → `be.Close()`。

等待 leader 和追平：

```go
func waitLeader(t *testing.T, nodes map[uint64]*testNode, timeout time.Duration) uint64 {
    t.Helper()
    deadline := time.Now().Add(timeout)
    for time.Now().Before(deadline) {
        leader := uint64(0)
        agreed := true
        for _, n := range nodes {
            l := n.rn.GetLeaderID()
            if l == 0 { agreed = false; break }
            if leader == 0 { leader = l } else if l != leader { agreed = false; break }
        }
        if agreed { return leader }
        time.Sleep(10 * time.Millisecond)
    }
    t.Fatal("没有在预算内选出稳定 leader")
    return 0
}

func waitApplied(t *testing.T, nodes map[uint64]*testNode, index uint64, timeout time.Duration) {
    t.Helper()
    deadline := time.Now().Add(timeout)
    for time.Now().Before(deadline) {
        ok := true
        for _, n := range nodes {
            applied, err := n.ap.GetConsistentIndex()
            if err != nil || applied < index { ok = false; break }
        }
        if ok { return }
        time.Sleep(10 * time.Millisecond)
    }
    t.Fatal("节点未在预算内追平目标索引")
}
```

> `Applier.GetConsistentIndex()` 是当前可用的“已应用索引”观测点。重启重放时，状态机在崩溃前可能已经落盘到更靠后的索引，因此它会领先于 Raft 正在重放的日志位置；用于 quiesce 判断是安全的，但不要要求它和本批 `lastAppliedIndex` 严格相等。`waitApplied` 只应传入当前可达的节点；被杀掉的节点不要放进去，否则一定会等到超时。

在 I0 提交一条写：

```go
reqID := fmt.Sprintf("test-%d", seq.Add(1))
n := nodes[leader]
waitCh := n.ap.RegisterWaiter(reqID)
cmd, _ := types.EncodePutCommandWithClientID(reqID, clientID, "k", "v", 0)
if err := n.rn.Node.Propose(ctx, cmd); err != nil {
    n.ap.RemoveWaiter(reqID)
    t.Fatal(err)
}
select {
case res := <-waitCh:
    if !res.Succeeded { t.Fatal(res.Err) }
case <-time.After(5 * time.Second):
    t.Fatal("apply 超时")
}
```

### 5.2 I1：全栈回环 Server

`server.NewServer` 需要真实的 `*transport.TCPTransport`，所以用回环地址 + 明文证书：

```go
func startServer(t *testing.T, id uint64, cfg config.Config, dir string) *server.Server {
    t.Helper()
    cfg.ListenAddr = cfg.Peers[id]
    cfg.CertFile, cfg.KeyFile, cfg.CAFile = "", "", "" // 测试走明文

    w, err := storage.OpenWAL(filepath.Join(dir, "wal"), filepath.Join(dir, "snap"))
    if err != nil { t.Fatal(err) }
    be, err := backend.NewBackend(filepath.Join(dir, "backend"))
    if err != nil { t.Fatal(err) }
    kv := mvcc.NewMVCC(be)
    ap := apply.NewApplier(kv)

    snap, err := w.LoadSnapshot()
    if err != nil { t.Fatal(err) }
    backendIndex, err := kv.GetConsistentIndex()
    if err != nil { t.Fatal(err) }
    if snap != nil && len(snap.Data) > 0 {
        if err := ap.RestoreIdempotentFromSnapshot(snap.Data); err != nil { t.Fatal(err) }
    }
    if snap != nil && len(snap.Data) > 0 && snap.Metadata.Index > backendIndex {
        if err := ap.ApplySnapshot(*snap); err != nil { t.Fatal(err) }
    }

    tr, err := transport.NewTCPTransport(cfg)
    if err != nil { t.Fatal(err) }

    srv := server.NewServer(cfg, w, tr, ap, kv)
    go srv.Start()
    return srv
}
```

端口分配：先 `net.Listen("tcp", "127.0.0.1:0")` 拿到一个空闲端口再关闭，把地址写进所有节点的 peers 表。关闭和重新监听之间有极小的竞争窗口；测试里应重试几次，不要用固定端口。

这一层可以直接调用 `srv.HandlePut`、`srv.HandleGet`、`srv.HandleTxn`、`srv.HandleRange`、`srv.Watch`，不需要 gRPC 和 TLS。要测 gRPC/SDK，再启动 `grpcapi.NewGRPCServer(srv).Start(port)`，或者用 `bufconn`（参考 [pkg/client/bufconn_test.go](../pkg/client/bufconn_test.go) 的测试模式）。

注意：

- 如果节点前面套了代理，`cfg.ListenAddr` 要设成真实监听地址 `L_id`，而 `cfg.Peers[id]` 指向代理地址 `A_id`；上面的 `cfg.ListenAddr = cfg.Peers[id]` 只适用于没有代理的回环拓扑。
- 不要照抄 `main` 里的 `time.Sleep(2 * time.Second)`；轮询 leader/就绪状态。
- `srv.Stop()` 会关闭 transport 和 MVCC，但不会关 WAL/backend；测试要自己收尾。
- `HandleGet` 失败时不一定代表数据不对，先看是不是 ReadIndex 超时（少数派/无 leader）。
- `Watch` 的 channel 缓冲只有 100，消费太慢会丢事件；测试里要持续消费。

### 5.3 I0 的故障包装器

```go
type linkPolicy struct {
    mu    sync.RWMutex
    rules map[[2]uint64]rule // (from,to) -> 策略
}

type rule struct {
    drop      bool
    duplicate bool
    delay     time.Duration
}

func (f *faultTransport) Send(msgs []raftpb.Message) {
    out := make([]raftpb.Message, 0, len(msgs))
    for _, m := range msgs {
        r := f.links.lookup(m.From, m.To)
        if r.drop { continue }
        if r.delay > 0 {
            // 注意：异步延迟会改变到达顺序，这本身是合法故障。
            m := m
            time.AfterFunc(r.delay, func() { f.MemoryTransport.Send([]raftpb.Message{m}) })
            continue
        }
        out = append(out, m)
        if r.duplicate { out = append(out, m) }
    }
    f.MemoryTransport.Send(out)
}
```

建议把随机故障的种子打印出来，失败时可以用同一个种子复现：

```go
seed := time.Now().UnixNano()
t.Logf("fault seed = %d", seed)
rng := rand.New(rand.NewSource(seed))
```

### 5.4 I1 的 TCP 代理实现要点

建议放在 `test/faultproxy` 或 `internal/transport/faultproxy`（仅测试构建）。核心逻辑：

1. 每个目标节点一个监听器；
2. 接受连接后读取第一帧，`proto.Unmarshal` 出 `raftpb.Message`，拿到 `From`；
3. 用 `(from, to)` 查策略；
4. 之后逐帧处理：转发、丢弃、延迟、复制；
5. 分区恢复时，关闭现有连接并重新允许 accept；
6. 为每条连接保持顺序，延迟用单 goroutine 队列，不要每条消息起一个 goroutine（否则会乱序到不可控）。

如果不想自己写，可以用 `toxiproxy`；它更擅长延迟/带宽类故障，单向断链仍建议按方向单独控制。

### 5.5 I2：进程 Harness

```go
cmd := exec.Command(bin,
    "-id", strconv.Itoa(id),
    "-raft-addr", raftAddr,
    "-grpc-addr", grpcAddr,
    "-peers", peers,
    "-grpc-peers", grpcPeers,
)
cmd.Dir = workDir
cmd.Stdout = logFile
cmd.Stderr = logFile
cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
if err := cmd.Start(); err != nil { t.Fatal(err) }
```

- 崩溃：`cmd.Process.Signal(syscall.SIGKILL)`；
- 暂停：`syscall.SIGSTOP`，恢复：`syscall.SIGCONT`；
- 重启：重新 `exec`，使用同一个数据目录；
- 就绪：轮询 gRPC 端口或直接 TCP 连接，不要固定 sleep；
- 收尾：`SIGKILL` 整个进程组，避免子进程残留。

进程 Harness 必须串行：metrics 端口是 `2112 + id` 固定的，两个测试同时跑会冲突。

### 5.6 时间预算与 Quiesce

测试里所有等待都应该有**明确预算**，并且预算要大于系统的最坏恢复时间：

| 事件 | 默认配置下的量级 | 测试加速后（Tick=20ms） |
|---|---|---|
| 心跳 | 100ms | 20ms |
| 选举超时 | 10 × 100ms = 1s | 200ms |
| leader 失联到新 leader 就绪 | 1–3s | 0.3–1s |
| ReadIndex 总预算 | 5s | 5s（常量，不受 Tick 影响） |
| 写提议等待 | 5s | 5s |
| 租约过期扫描 | 2s 一次 | 2s 一次 |
| 快照阈值 | 10000 条 | 10000 条（常量） |

**Quiesce（静默）流程**：在断言“所有节点状态一致”之前，先停止客户端流量，等待所有可达节点的 `appliedIndex` 追平同一个目标索引，然后再比较状态摘要。不要用固定 sleep 代替 quiesce。

```text
1. 停止新请求
2. 记录 leader 的 commitIndex / 最后一条日志索引
3. 轮询各节点 appliedIndex >= target
4. 比较状态机摘要、成员表
5. 对不可达节点单独记录“未参与比较”，不要强行要求它追平
```

---

## 6. 观测与判定

### 6.1 请求历史

每次客户端操作记录一行 JSONL，至少包含：

```json
{
  "seq": 42,
  "client_id": "c1",
  "request_id": "c1-42",
  "op": "PUT",
  "key": "k",
  "value": "v",
  "start": "2026-12-04T21:00:00.000Z",
  "end": "2026-12-04T21:00:00.120Z",
  "node": "minietcd-2",
  "result": "ok",
  "revision": 17
}
```

`result` 只允许三种：`ok`、`fail`、`unknown`。超时、连接断开、`DeadlineExceeded` 默认是 `unknown`，不是 `fail`。

历史必须在**客户端**记录：服务端只能看到已经到达并提交的操作，看不到“客户端超时但请求可能已执行”的请求。完整的线性一致性检查可以接 Porcupine（Go）或 Jepsen 风格的 checker；不想引入依赖时，至少实现 read-your-writes、monotonic reads 和 CAS 唯一性三个局部断言（对应 L-02、L-04）。

### 6.2 状态摘要

不要比较整份 WAL。用摘要：

| 摘要 | 内容 | 用途 |
|---|---|---|
| 状态机摘要 | 排序后的 key/value + 当前 revision + lease 绑定 | C-05、S-03、D-01 |
| 日志摘要 | 每节点 first/last index、term；抽样若干 index 的 term | C-03、C-07 |
| 成员摘要 | 排序后的 `(id, raftAddr, grpcAddr)` | C-08、D-04 |
| 索引摘要 | 每节点 `appliedIndex`、`consistentIndex`、`commitIndex` | 追平判断 |

### 6.3 现有可观测点

- [GetLeaderID](../internal/raftnode/node.go#L586)
- [Membership](../internal/raftnode/node.go#L498)
- `Applier.GetConsistentIndex()` / `MVCC.GetConsistentIndex()`
- `MVCC.Get` / `GetAtRevision` / `Range` / `GetMembers` / `GetSnapshot`
- Prometheus metrics（Raft 状态、请求数等）

缺口：看不到 `term`、`state`、`commitIndex`、`lastIndex`，也看不到日志内容。建议增加一个仅测试使用的接口：

```go
type NodeStatus struct {
    ID           uint64
    State        string // follower/candidate/leader
    Term         uint64
    Leader       uint64
    CommitIndex  uint64
    AppliedIndex uint64
    LastIndex    uint64
}
```

### 6.4 判定规则

| 情况 | 判定 |
|---|---|
| 两个 leader 在同一 term 内都提交了日志 | 安全性问题，立即失败 |
| 已返回成功的写入在恢复后消失 | 安全性问题，立即失败 |
| 少数派写请求返回成功 | 安全性问题，立即失败 |
| 少数派读返回旧数据 | 安全性问题，立即失败 |
| 少数派请求超时/Unavailable | 正确行为，不是失败 |
| 节点暂时落后 | 正确行为，等待 quiesce |
| 客户端超时但结果未知 | 不判失败，检查历史是否可解释 |
| 恢复时间超过预算 | 活性问题，标记为失败但单独归类 |

失败时保存：节点日志、请求历史、状态摘要、WAL/快照目录、metrics 快照。没有这些，复现成本会非常高。

---

## 7. 场景矩阵

下表把“故障”映射到“期望行为”和“要检查的不变量”。不变量编号来自 [consistency-invariants.md](./consistency-invariants.md)。

| ID | 场景 | 注入方式 | 期望行为 | 关联不变量 | 测试层 |
|---|---|---|---|---|---|
| F-01 | 停止一个 follower | I0 停 Run + Close / I2 `kill -9` | 2/3 仍可写；停掉的节点不再响应 | L-01、L-05、C-05 | T2/T4 |
| F-02 | 重启 follower | 同目录重启 | 追平后状态与 leader 一致 | C-03、C-05、D-01 | T2/T4 |
| F-03 | 杀死 leader | I0 停 leader + Close / I2 `kill -9` | 选举新 leader；已确认写入不丢；旧 leader 的未提交后缀可被截断 | C-01、C-04、C-05、L-06 | T2/T4 |
| F-04 | 暂停 leader | `SIGSTOP` / `docker pause` | follower 超时选举；恢复后旧 leader 退位，不双主 | C-01、L-01 | T4 |
| F-05 | 少数派分区 | I1 切断一个节点入站 | 少数派不能提交；读失败而不是读旧值 | L-01、L-05、L-06 | T2 |
| F-06 | 隔离 leader | I1 切断 leader 所有方向 | 多数派选新 leader；旧 leader 不能提交 | C-01、C-04、L-05 | T2 |
| F-07 | 单向分区 | I1 只断 `leader→follower` | 只断言安全性；活性可能暂时不可用 | C-01、C-03、L-05 | T2 |
| F-08 | 随机丢包 | I0/I1 按 20%–50% 丢 | 最终收敛；不出现安全性问题 | C-03、C-05、L-01 | T2 |
| F-09 | 重复/乱序 | I0 复制、延迟 | Raft 容忍重复；状态机效果最多一次 | S-02、C-03 | T2 |
| F-10 | 网络恢复 | 撤销 F-05/F-06 | 所有节点收敛；已提交写入保留 | D-01、C-05 | T2 |
| F-11 | 快照写入中崩溃 | I4 在 `SaveSnapshot` 窗口 `kill -9` | 重启后要么旧快照，要么完整新快照；不损坏 | D-02 | T4 |
| F-12 | 截断 WAL 后崩溃 | I4 在 `Truncate` 窗口 `kill -9` | 快照 + 剩余 WAL 恢复；不丢已提交数据 | D-01、D-02 | T4 |
| F-13 | 落后 follower 追赶 | 停 follower，写入超过阈值，再重启 | leader 发送快照；追平后状态一致 | D-03、S-05 | T2/T4 |
| F-14 | 分区期间改成员 | 隔离一个节点，同时 Add/Remove | 有 quorum 才提交；恢复后成员表收敛 | C-08、D-04 | T2 |
| F-15 | 切主期间租约过期 | 短 TTL + 杀 leader | 新 leader 继续扫描并撤销；key 最终删除 | S-07 | T2 |
| F-16 | 切主期间 Watch | 持续写 + 杀 leader | 已投递事件有序；允许缺口；重连后可从 revision 补 | S-08 | T3 |
| F-17 | 读期间分区 | 少数派读 | 返回失败/超时，不返回旧值 | L-01、L-02 | T2 |
| F-18 | fsync 失败 | I4 包装 `Save` 返回错误 | 已确认写入不丢；这次未确认的写入结果未知；进程按 crash 处理 | D-01 | T4 |
| F-19 | 时钟偏移 | 调整节点时间/注入偏移 | 只能验证文档语义；不要求精确到期 | S-07 | T4 |
| F-20 | 长时间浸泡 | 随机故障 + 持续负载 | 无安全性问题；资源不泄漏 | 全部、D-05 | T5 |

使用建议：

- **每次 PR** 跑 F-01～F-03、F-05～F-10、F-17；
- **nightly** 跑 F-11～F-16、F-18；
- **发布前** 跑 F-19、F-20。

---

## 8. 四个操作手册

### 8.1 杀死 leader

1. 启动三节点，等待稳定 leader `L`。
2. 写入 10 个 key，等待所有节点 `appliedIndex` 追平。
3. 停止 `L`（I0 关闭 `stop` 并 `ft.Close()` 注销收件箱；I2 `kill -9`）。
4. 在 3 秒预算内轮询新 leader；记录切换耗时。
5. 写入 10 个新 key，确认成功。
6. 用同一数据目录重启 `L`；等待它追平。
7. 断言：
   - 两个阶段所有返回成功的写入都能读到；
   - 新 leader 的 term 大于旧 leader（需要 `Status()` 观测；暂时没有时，至少记录切换前后 leader ID）；
   - 重启后的 `L` 与 leader 在重叠日志上 term/index 一致；
   - 旧 leader 未提交的后缀被截断，不出现“已提交却被覆盖”。

### 8.2 对称分区

1. 启动三节点全栈，所有节点 peers 指向代理地址。
2. 切断节点 2 的所有入站连接（或 `docker network disconnect`）。
3. 通过节点 1 写一个 key，应成功（2/3）。
4. 通过节点 2 读同一个 key，应失败/超时，不能返回旧值。
5. 恢复节点 2，等待追平。
6. 断言：
   - 节点 2 最终能看到 key；
   - 分区期间没有“少数派写成功”；
   - 若节点 2 是旧 leader，恢复后已退位。

### 8.3 崩溃恢复与持久化

1. 启动三节点进程集群。
2. 客户端写 key，等到返回成功（此时已提交到多数派）。
3. `kill -9` 一个节点；重启它。
4. 等待追平，读取 key，必须存在。
5. 重复一次“杀死 leader”的版本；已确认写入仍必须存在。
6. 反例：在客户端收到成功之前杀死节点，结果记为 `unknown`，**不要**断言 key 一定存在或一定不存在。

### 8.4 快照追赶

1. 停掉一个 follower。
2. 向 leader 写入超过 `snapshotThreshold`（10000）条日志，触发快照和 WAL 截断。
3. 重启 follower；它的 `nextIndex` 已经落在 leader 压缩掉的范围之前，leader 应发送快照。
4. 断言：
   - follower 的 `appliedIndex` 跳到快照索引并继续追平；
   - follower 状态机摘要与 leader 一致；
   - follower 的 WAL 分段被截断，但快照之后的日志仍存在。

`Config.SnapshotThreshold` 已经配置化（默认仍是 10000）。进程内用例
[TestSnapshotCatchUpAfterLogCompaction](../test/integration/snapshot_catchup_test.go)
把阈值设为 200，停掉一个 follower 后向 leader 写 1300 条：写入量超过
`CompactRetainCount`（1000），leader 压缩掉 follower 需要的日志，重启后只能通过
快照追赶。断言 follower 的 `SnapshotIndex` 前进到 leader 的快照索引，而不是只检查
“最终读得到数据”（普通日志复制也能做到）。

如果只想精确覆盖快照/WAL 截断路径，仍可以用 T1 的脚本化 `Ready`
（参考 [loop_truncate_test.go](../internal/raftnode/loop_truncate_test.go)）。另外，
配置变更（`membershipChanged`）会立即触发一次快照
（[loop.go](../internal/raftnode/loop.go#L245)），所以动态成员测试比纯写入更容易走到快照路径。

---

## 9. 常见误判与 flaky 处理

| 现象 | 常见原因 | 处理 |
|---|---|---|
| 500ms 内没选出新 leader | 预算太紧，`-race` 下更慢 | 用 2–5s 预算，或降低 Tick |
| follower 读不到刚写的 key | 写还没提交/应用，或读打到了落后节点 | 先等写返回成功，再等 appliedIndex 追平 |
| 重启后读不到 key | 写没有在多数派落盘就返回了成功（真 bug），或读的是未追平的节点 | 先确认写成功语义，再 quiesce |
| Watch 少了事件 | channel 满（缓冲 100）被丢弃 | 只断言“已投递事件有序”，允许缺口 |
| 重复 Txn 返回不同结果 | 重启重放后幂等缓存命中，返回的是占位结果 | 断言状态机效果最多一次，不断言返回值相同 |
| 节点迟迟不追平 | 正常落后；或分区未真正恢复 | 轮询而不是 sleep；检查连接状态 |
| 测试进程直接退出 | 存储/应用错误触发 `log.Fatalf` | 磁盘故障改用子进程 |
| 端口冲突 | 固定端口或并行测试 | 动态端口，进程测试串行 |
| 收件箱满导致丢消息 | `MemoryNetwork` 缓冲 1000 | 降低测试写入速率，或后续加过滤钩子 |
| 租约到期时间对不上 | 过期扫描每 2s 一次，且依赖 leader 本地时钟 | 用“最终删除”而不是“精确时刻”断言 |

---

## 10. CI 与执行策略

| 套件 | 命令形态 | 频率 | 超时 |
|---|---|---|---|
| 确定性单测 | `go test -race ./internal/raftnode ./internal/apply` | 每次 PR | 2min |
| 进程内集群 | `go test -race -tags=fault ./test/integration` | 每次 PR | 5min |
| 全栈回环 | `go test -race -tags=fault ./test/fullstack` | 每次 PR/nightly | 10min |
| 进程/容器 | `go test -tags=e2e ./test/e2e` | nightly/手动 | 20min |
| 浸泡 | `go test -tags=soak ./test/soak -timeout=40m` | 每周/发布前 | 40min |

> 表中的 `./test/...` 是建议的套件位置，落地时按实际目录调整；重点是分层、超时和失败归档，不是路径本身。

建议：

- 现有的 `scripts/stress_*.sh` 可以直接作为背景负载：一边压测，一边注入故障，比空闲集群更能暴露问题；
- 失败时上传节点日志、请求历史 JSONL、状态摘要和数据目录；
- 打印随机种子，支持 `-seed` 复现；
- 用 `-count=1` 禁用缓存，用 `-shuffle=on` 暴露顺序依赖；
- 故障测试不要 `t.Parallel()` 共享端口/目录；
- 安全断言失败立即终止，活性断言可以重试后判定；
- 把“测试环境不稳定”与“产品 bug”分开归类，避免把 flaky 当成回归。

---

## 11. 落地顺序

1. **观测先行**：补 `Status()`（term/state/commitIndex/appliedIndex）和状态摘要；把现有快照/截断测试整理成 T1 套件。
2. **I0 三节点 Harness**：实现 `faultTransport`，覆盖 F-01～F-03、F-05～F-10。
3. **全栈回环**：用明文 TCP + 直接调用 `Server` 方法，覆盖线性一致读、Txn、Watch、租约。
4. **TCP 代理**：加入延迟、断链、单向分区，覆盖 F-07 和更真实的恢复时序。
5. **进程/容器**：加入 `kill -9`、`SIGSTOP`、快照/截断崩溃，覆盖 F-11～F-13、F-18。
6. **浸泡与 CI**：随机故障 + 持续负载，接入 nightly 和发布门禁。

每一步的验收标准：能在失败时自动保存“请求历史 + 节点状态 + 日志”，并且能用种子复现。

---

## 12. 反模式

- 用固定 `sleep` 等状态，而不是轮询条件。
- 把“少数派请求失败”当成 bug。
- 把“客户端超时”当成写入失败；它通常是 `unknown`。
- 要求所有节点在任意时刻 `appliedIndex` 相同。
- 只测“杀 follower”，不测“杀 leader”“暂停 leader”“单向分区”。
- 在进程内注入磁盘错误，然后困惑于测试进程被 `log.Fatalf` 杀掉。
- 用 `SIGTERM` 测崩溃恢复。
- 在同一个测试里同时注入多种故障，失败后无法归因。
- 让 `MemoryNetwork` 的 1000 缓冲和 `TCPTransport` 的 1024 队列在高压下替你做“丢包测试”，却把它当成确定性结果。
- 只看最终 key 是否存在，不检查日志匹配、任期、成员表和 revision。

---

## 附录 A：关键参数与默认值

| 参数 | 默认值 | 位置 | 测试含义 |
|---|---|---|---|
| `TickInterval` | 100ms | [config.go](../internal/config/config.go#L38) | 可调小加速选举 |
| `ElectionTick` | 10 | [config.go](../internal/config/config.go#L39) | 默认选举超时 1s |
| `HeartbeatTick` | 1 | [config.go](../internal/config/config.go#L40) | 默认心跳 100ms |
| `Config.SnapshotThreshold` | 10000（`config.DefaultSnapshotThreshold`） | [config.go](../internal/config/config.go) | 触发快照所需日志数；测试可覆盖 |
| `CompactRetainCount` | 1000 | [loop.go](../internal/raftnode/loop.go#L14) | 压缩后保留的最近日志条数 |
| `compactRetainCount` | 1000 | [loop.go](../internal/raftnode/loop.go#L16) | 压缩后保留的日志数 |
| 租约扫描间隔 | 2s | [node.go](../internal/raftnode/node.go#L797) | 过期删除的粒度 |
| `readIndexTimeout` | 5s | [node.go](../internal/raftnode/node.go#L108) | 读屏障总预算 |
| `readIndexAttemptTimeout` | 2s | [node.go](../internal/raftnode/node.go#L114) | 单次 ReadIndex 等待 |
| `readIndexRetryDelay` | 50ms | [node.go](../internal/raftnode/node.go#L117) | 重试间隔 |
| 写等待超时 | 5s | [server.go](../internal/server/server.go#L161) | `proposeAndWait` |
| `dialTimeout` | 500ms | [tcp_transport.go](../internal/transport/tcp_transport.go#L25) | 建连超时 |
| `writeTimeout` | 1s | [tcp_transport.go](../internal/transport/tcp_transport.go#L26) | 单次写超时 |
| `retryInterval` | 1s | [tcp_transport.go](../internal/transport/tcp_transport.go#L27) | 重连冷却 |
| 发送队列 | 1024 | [tcp_transport.go](../internal/transport/tcp_transport.go#L254) | 满了就丢 |
| 接收队列 | 1024 | [tcp_transport.go](../internal/transport/tcp_transport.go#L80) | 满了会阻塞读取 |
| 内存收件箱 | 1000 | [memory_network.go](../internal/transport/memory_network.go#L26) | 满了就丢 |
| 单帧上限 | 64MiB | [tcp_transport.go](../internal/transport/tcp_transport.go#L23) | 超限断开连接 |
| 幂等缓存 | 10000 | [apply.go](../internal/apply/apply.go#L20) | 超出后旧请求 ID 可能不再命中 |
| Watch 缓冲 | 100 | [server.go](../internal/server/server.go#L452) | 满了丢事件 |
| 启动等待 | 2s | [main.go](../cmd/mini-etcd/main.go#L189) | 进程测试不要照抄 |

## 附录 B：代码索引

| 主题 | 位置 |
|---|---|
| Raft 传输接口 | [node.go](../internal/raftnode/node.go#L22) |
| Raft 存储接口 | [node.go](../internal/raftnode/node.go#L31) |
| Applier 接口 | [node.go](../internal/raftnode/node.go#L43) |
| 内存网络与丢包 | [memory_network.go](../internal/transport/memory_network.go#L42) |
| 内存传输适配器 | [memory.go](../internal/transport/memory.go#L7) |
| TCP 发送/丢弃 | [tcp_transport.go](../internal/transport/tcp_transport.go#L179) |
| TCP 重连冷却 | [tcp_transport.go](../internal/transport/tcp_transport.go#L338) |
| Raft 主循环 | [loop.go](../internal/raftnode/loop.go#L34) |
| 快照/WAL 截断 | [loop.go](../internal/raftnode/loop.go#L245) |
| 读屏障 | [node.go](../internal/raftnode/node.go#L617) |
| 租约扫描 | [node.go](../internal/raftnode/node.go#L800) |
| Server 构造 | [server.go](../internal/server/server.go#L70) |
| 提议并等待 | [server.go](../internal/server/server.go#L161) |
| Watch 广播 | [server.go](../internal/server/server.go#L522) |
| 幂等应用 | [apply.go](../internal/apply/apply.go#L105) |
| WAL 保存/快照 | [wal.go](../internal/storage/wal.go#L313) |
| 快照原子写 | [wal.go](../internal/storage/wal.go#L542) |
| 启动与恢复 | [main.go](../cmd/mini-etcd/main.go#L108) |
| 现有截断测试 | [loop_truncate_test.go](../internal/raftnode/loop_truncate_test.go) |
