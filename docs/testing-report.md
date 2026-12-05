# 故障注入与一致性测试报告

本报告记录测试最小闭环的一次真实执行：3 节点进程内 Raft 集群、4 类故障场景、
5 条安全不变量、快照追赶、Porcupine 线性一致性检查、明文 TCP 全栈回环、真实进程
SIGKILL 崩溃恢复，以及失败留证与固定种子复现。数字来自本机 2026-12-05 的一次运行，
可用文末命令重跑。

## 执行条件

| 项 | 值 |
|---|---|
| 代码基线 | `dbd7cdc` + 本次工作区改动 |
| 环境 | Linux 7.0.0-44-generic / amd64，Go 1.26.3 |
| 一键命令 | `make test-fault`（含主用例）；`make test-linearizability`（只跑线性一致性）；`make test-fullstack`（只跑全栈回环）；`make test-process`（真实进程崩溃恢复） |
| 等价命令 | `go test -race -tags=fault -count=1 -timeout 5m -v ./test/integration/ -seed 12345`；真实进程：`go test -race -tags=process -count=1 -timeout 3m -v ./test/integration/ -run '^TestProcess' -seed 12345` |
| CI 门禁 | `fault-consistency` job 跑 `make test-fault`；`process-crash-recovery` job 跑 `make test-process`（`process` 构建标签不在默认 `go test ./...` 内，必须显式执行）；两个 job 都使用与 `build-and-test` 相同的 `paths-filter`（仅代码变更时运行）、`timeout-minutes: 5`，失败分别上传现场 |
| 种子 | `12345`（固定；报告中的受害者、写入条数与客户端操作序列都由它决定） |
| 总耗时 | 故障套件 `50.268s`（`go test` 包级统计；其中线性一致性主用例 23.98s，全栈回环 4 个用例合计 1.93s，快照追赶 9.66s）；真实进程单次 `8.44s`（包级 `9.473s`） |
| 结果 | 故障套件 16/16 PASS；真实进程 1/1 PASS |

## 核心场景 × 不变量

| 场景 | 测试 | 覆盖不变量 | 结果 | 耗时 | seed |
|---|---|---|---|---|---|
| 停 Follower | `TestScenarioStopFollower` | C-01、C-06、L-03、S-03/C-05 | PASS | 0.88s | 12345 |
| 杀 Leader 后同目录重启 | `TestScenarioRestartLeaderSameDir` | C-01、C-06、L-03、S-03/C-05 | PASS | 1.27s | 12345 |
| 隔离 Leader / 少数派 | `TestScenarioIsolateLeaderMinority` | C-01、C-06、L-03、L-05、S-03/C-05 | PASS | 4.05s | 12345 |
| 分区恢复后收敛 | `TestScenarioPartitionRecoveryConverges` | C-01、C-06、L-03、L-05、S-03/C-05 | PASS | 2.95s | 12345 |
| 种子随机故障 | `TestScenarioSeededFaultQuiesce` | C-01、C-06、L-03、L-05、S-03/C-05 | PASS | 2.48s | 12345 |

不变量含义：

- **C-01**：同一 term 最多一个可提交写成功的 Leader；
- **C-06**：`applied <= commit <= lastLog`，且单进程生命周期内不回退；
- **L-03**：写成功后，从其他节点做线性读能看到该值；
- **L-05**：少数派上的写和线性读必须失败，不能假成功；
- **S-03/C-05**：quiesce 后各节点 revision、consistentIndex 与完整逻辑摘要一致；
  摘要覆盖 MVCC（最新值、revision、租约、成员表）以及幂等表的 key 集合与 LRU
  顺序，但**不比较**幂等表缓存的结果（Txn 重放后结果可能不同）。

## 辅助用例

| 验证点 | 测试 | 结果 | 耗时 |
|---|---|---|---|
| 3 节点在预算内选出稳定 Leader，成员表就绪 | `TestClusterElectsLeaderWithinBudget` | PASS | 0.41s |
| `faultTransport` 精确切断单向链路、恢复、重复注入 | `TestFaultTransportCutsDirectedLink` | PASS | 0.10s |
| 隔离 Follower 后多数派提交，恢复后摘要一致 | `TestClusterIsolatesFollowerAndRecovers` | PASS | 0.82s |
| follower 日志被压缩后通过快照追赶 | `TestSnapshotCatchUpAfterLogCompaction` | PASS | 9.66s；停 follower 后写 1300 条，leader 快照索引 1203；重启 follower 的 `SnapshotIndex` 从 3 跳到 1203，三节点摘要一致 |

### 快照追赶（T2）

`Config.SnapshotThreshold` 默认仍是 10000，但测试可以把它调小。本用例把阈值设为
200，在停掉一个 follower 后向 leader 写 1300 条真实数据：

1. 写入量超过 `raftnode.CompactRetainCount`（1000），同时阈值调小，
   leader 会生成快照并把 `SnapshotIndex - 1000` 之前的日志压缩掉；
2. 被停 follower 的日志末尾仍停在压缩边界之前，重启后 `nextIndex` 落在
   leader 的 `firstIndex` 之前，只能通过快照追赶；
3. 断言 follower 的 `SnapshotIndex` 前进到 leader 的快照索引（普通日志复制
   不会推进这个字段），随后继续追平到 leader 的 `AppliedIndex`；
4. 最后比较三节点摘要，确认 MVCC 与幂等表状态完全一致。

这样不用写一万条日志也能覆盖“快照追赶”路径；默认配置下生产行为不变。

## 线性一致性（Porcupine）

工作负载：3 节点进程内集群，4 个并发客户端各顺序执行 2500 条逻辑操作，
共 1 万条；key 从 8 个 key 中随机选择，60% put、40% get。写请求发给当前
稳定 Leader 并等待本地状态机应用；读请求轮询 3 个节点，先做 ReadIndex 再读
本地 MVCC。每个逻辑写有稳定的 `client_request_id`，重试复用它；单次尝试
超时的写记 `unknown`，不进入交给 Porcupine 的成功历史。

| 验证点 | 测试 | 结果 | 关键数据 |
|---|---|---|---|
| 模型能拒绝非法历史（防止“永远返回 true”） | `TestPorcupineKVModelSanity` | PASS | 顺序读旧值判 `Illegal`，并发读旧值判 `Ok` |
| 超时写记 `unknown`，不进入成功历史 | `TestHistoryUnknownResult` | PASS | 2 次 150ms 超时尝试；`history.jsonl` 1 条 unknown，`porcupine-history.jsonl` 为空 |
| 1 万条并发历史的线性一致性 | `TestLinearizabilityPorcupine` | PASS | 10,000 ops / 8 partitions；工作负载 18.895s，Porcupine 检查 49ms，结果 `Ok` |

现场文件：`history.jsonl`（全部逻辑操作，含 unknown/error）、
`porcupine-history.jsonl`（只含 ok，交给 Porcupine 的输入）。
若判定为 `Illegal`，测试会额外生成 `porcupine.html`，用浏览器打开即可
查看反例与部分线性化顺序。

## 全栈回环（明文 TCP + 真 Server）

这组用例把 Transport 从 MemoryNetwork 换成真实 `TCPTransport`，并组装完整的
`server.Server`（真实 Raft、WAL、bbolt/MVCC/Applier），直接调用
`HandlePut/HandleGet/HandleTxn/Watch`，不启动 gRPC。它覆盖的是客户端与状态机
之间除 gRPC 编解码外的真实路径：TCP 建连、日志复制、ReadIndex 跨节点读、
Watch 事件分发，以及 Leader 切换后的重试。

实现位于 `test/integration/fullstack_harness_test.go` 与
`test/integration/fullstack_test.go`；每个节点使用独立的数据目录，端口由
`127.0.0.1:0` 动态预留，避免测试之间互相冲突。

| 验证点 | 测试 | 结果 | 关键数据 |
|---|---|---|---|
| 写 Leader、任意节点线性读（L-02 读己之写） | `TestFullStackPutGetReadIndex` | PASS | 0.39s；Leader 写 v1，3 个节点均通过 HandleGet 读到 v1 |
| CAS 唯一赢家（L-04） | `TestFullStackTxnCASUniqueWinner` | PASS | 0.37s；8 个并发竞争者恰好 1 个 `Succeeded=true`；值已存在后的 CAS 失败 |
| Watch 跨节点分发 | `TestFullStackWatchAcrossNodes` | PASS | 0.37s；3 个节点各收到精确/前缀事件，key、value、revision 一致 |
| Leader 切换后的跨节点幂等重试（S-02） | `TestFullStackIdempotentRetryAfterLeaderChange` | PASS | 0.81s；旧 Leader 停止后重试同一 `client_request_id`，revision 不变，consistentIndex 6→7 |

现场策略与故障用例一致：失败时保留 `meta.json`、`status.json`、`events.log`
和各节点 `wal/snap/backend` 数据目录；`status.json` 里包含每个节点的
`NodeStatus` 与 `StateDigest`。成功用例默认清理，`MINI_ETCD_KEEP_ARTIFACTS=1`
可保留。

边界：这组用例不启动 gRPC，因此 proto 编解码与 Follower -> Leader 的网络转发
不在覆盖内；它验证的是转发“落地之后”的 Server 真实路径。

## 真实进程崩溃恢复（T4-lite）

前面的 T2 故障场景是在同一个测试进程里停止节点，节点仍会走正常的
`Server.Stop`/`Close` 路径；它不能证明进程被 `SIGKILL` 后 WAL/bbolt 能从
磁盘恢复。这一组用例编译并启动 3 个真实的 `mini-etcd` 二进制，走完整的
`main.go` 启动路径：`OpenWAL`、bbolt、`LoadSnapshot`、`RestartNode`、
启动 gRPC。

场景：

1. 三个真实进程通过动态端口组成集群，轮询 gRPC 找到 Leader；
2. 从一个 Follower 写入三条已确认数据（客户端只连该 Follower，服务端把写
   转发给 Leader，顺带覆盖真实的 Follower -> Leader gRPC 转发）；
3. 对 Leader 发 `SIGKILL`，剩余两个节点选出新 Leader 并读回数据；
4. 用同一个 data-dir 重启旧 Leader，只传 `-id`、`-data-dir` 和空 TLS 参数，不传任何
   raft/gRPC/peers 参数；
5. 从重启后的旧 Leader 读回崩溃前的三条写入（D-01）；
6. 让重启后的旧 Leader 作为客户端，把一条新写入转发给当前 Leader，
   再从三个节点读回（成员表恢复 + 重新加入复制组）。

| 验证点 | 测试 | 结果 | 关键数据 |
|---|---|---|---|
| SIGKILL Leader + 同目录重启（D-01） | `TestProcessLeaderCrashRecovery` | PASS | 8.44s；3 条已确认写；新 Leader 读回；旧 Leader 仅凭 `-id`/`-data-dir`/空 TLS 参数重启后读回 |
| 成员表恢复（D-04 的地址恢复部分） | `TestProcessLeaderCrashRecovery` | PASS | 重启节点从状态机恢复 3 个成员的 raft/gRPC 地址，并能向新 Leader 转发新写入 |
| 真实进程连续运行 | 同上 `-count=3` | PASS | 25.914s；三次分别在 node 3/1/2 上杀 Leader，均恢复 |

重启日志的关键观测点（节选）：

```text
[Node 2] 从状态机恢复成员表: map[1:{...} 2:{...} 3:{...}]
[Node 2] 检测到 WAL，重新启动 Raft 节点 (Restart)
newRaft 2 [peers: [1,2,3], term: 2, commit: 11, applied: 3, lastindex: 11]
[mvcc] Put: appliedIndex 5 <= current consistentIndex 11, skipping duplicate entry
...
2 [term: 2] received a MsgHeartbeat message with higher term from 3 [term: 3]
2 became follower at term 3
raft.node: 2 elected leader 3 at term 3
gRPC API Server 启动，监听 [::]:45485
```

现场策略：失败时保留 `meta.json`、`processes.json`、每个进程的
`node-*.log`（重启使用 `node-*-restart-N.log`）和各节点 `data/node-*/`
下的 `wal/snap/backend`；成功用例默认清理，`MINI_ETCD_KEEP_ARTIFACTS=1`
可保留。

边界：这是 T4-lite，不是完整的 T4。只覆盖单次 `SIGKILL` Leader 和普通
数据规模，不在快照落盘或 WAL 截断窗口内注入崩溃，也不模拟掉电/全集群
崩溃；为不依赖未提交的测试证书，进程测试显式关闭 TLS，使用明文 gRPC 和
Raft TCP。进程测试必须串行：metrics 端口是 `2112 + id` 固定值。

D-01 的断言口径是“重启后的节点最终能读到已确认写”：它可能来自本地 WAL
重放，也可能来自新 Leader 的日志追赶；测试不区分两者。若要单独证明某个
节点本地磁盘是唯一副本，需要隔离其他节点，这超出 T4-lite。

## 稳定性与复现

- 单次运行：`16/16 PASS`，`50.268s`（含线性一致性主用例 23.98s、全栈回环 1.93s、
  快照追赶 9.66s）。
- P0 故障子集此前连续运行 10 次：`131.081s` PASS，无 flaky。
- 线性一致性主用例单独 `-count=3` 连续运行：`63.644s`，3 次均为 `Ok`。
- 全栈回环 4 个用例 `-count=3` 连续运行：`7.100s` PASS。
- 快照追赶单独 `-count=3` 连续运行：`27.861s` PASS，3 次均安装 leader 快照并追平。
- 真实进程崩溃恢复 `-count=3` 连续运行：`25.914s` PASS，三次杀死的 Leader
  分别是 node 3/1/2，均能从同目录恢复。
- 固定 `-seed 12345` 时，`seed_scenario_test.go` 的受害者、写入条数和探针序列可重复；
  主用例的客户端操作序列也由同一个 seed 决定。
  `meta.json` 里保存同一个 seed 和可直接执行的重跑命令。
- 失败时现场保留在 `test_logs/fault-artifacts/<TestName>-*/`：
  `meta.json`（seed、重跑命令）、`status.json`（节点状态/摘要/链路策略）、
  `events.log`、`data/node-{1,2,3}/`；还包含 `history.jsonl`、
  `porcupine-history.jsonl`（违例时含 `porcupine.html`）。成功用例默认清理，
  `MINI_ETCD_KEEP_ARTIFACTS=1` 可保留。
- 真实进程失败时额外保留 `processes.json`（PID、地址、启动次数、退出状态）
  和每个进程的 `node-*.log` / `node-*-restart-N.log`。

## 范围与诚实边界

本报告证明的是最小闭环：进程内 3 节点、定向断链/停节点、多数派可用性、
5 条安全断言、最终状态收敛、follower 日志被压缩后的快照追赶，健康集群上
1 万条 put/get 历史的线性一致性，明文 TCP + 真 Server 上的
Put/Get/Txn/Watch 回环，以及真实进程 `SIGKILL` Leader 后的同目录崩溃恢复。
它不声称：

- 任意时刻崩溃的一致性：T4-lite 只覆盖单次 `SIGKILL` Leader 和普通数据规模；
  快照追赶只在 T2（进程内）覆盖，真实进程在快照落盘/WAL 截断窗口内崩溃、
  掉电、全集群崩溃、滚动重启仍未覆盖；
- 故障期间完整客户端历史的线性一致性（主用例是健康集群；known/unknown
  混合的故障历史仍会排除 unknown，因此不是全量历史检查）；
- 跨 key 事务、Watch 事件流的线性一致性；
- 全量 gRPC 接口的编解码与转发：全栈回环不经过 gRPC；T4-lite 的普通写只
  覆盖了 Put 的 Follower→Leader 转发，未覆盖 Watch/Lease 等流式接口；
- Watch 不丢事件、租约到期瞬间精确回收等超出文档承诺的语义。

重跑并刷新本报告：

```bash
make test-fault
make test-linearizability
make test-fullstack
make test-process
go test -race -tags=process -count=3 -timeout 3m ./test/integration/ -run '^TestProcess' -seed 12345
go test -race -tags=fault -count=10 -timeout 10m ./test/integration/ -seed 12345
```
