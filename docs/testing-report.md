# 故障注入与一致性测试报告

本报告记录测试最小闭环的一次真实执行：3 节点进程内 Raft 集群、4 类故障场景、
5 条安全不变量、Porcupine 线性一致性检查、明文 TCP 全栈回环，以及失败留证与
固定种子复现。数字来自本机 2026-12-05 的一次运行，可用文末命令重跑。

## 执行条件

| 项 | 值 |
|---|---|
| 代码基线 | `db832cd` + 截至此次提交的工作区改动 |
| 环境 | Linux 7.0.0-44-generic / amd64，Go 1.26.3 |
| 一键命令 | `make test-fault`（含主用例）；`make test-linearizability`（只跑线性一致性）；`make test-fullstack`（只跑全栈回环） |
| 等价命令 | `go test -race -tags=fault -count=1 -timeout 5m -v ./test/integration/ -seed 12345` |
| CI 门禁 | `fault-consistency` job，`timeout-minutes: 5`，失败上传现场 |
| 种子 | `12345`（固定；报告中的受害者、写入条数与客户端操作序列都由它决定） |
| 总耗时 | `36.366s`（`go test` 包级统计；其中线性一致性主用例 19.59s，全栈回环 4 个用例合计 1.94s） |
| 结果 | 15/15 PASS |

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
- **S-03/C-05**：quiesce 后各节点 revision、consistentIndex 与逻辑摘要一致。

## 辅助用例

| 验证点 | 测试 | 结果 | 耗时 |
|---|---|---|---|
| 3 节点在预算内选出稳定 Leader，成员表就绪 | `TestClusterElectsLeaderWithinBudget` | PASS | 0.41s |
| `faultTransport` 精确切断单向链路、恢复、重复注入 | `TestFaultTransportCutsDirectedLink` | PASS | 0.10s |
| 隔离 Follower 后多数派提交，恢复后摘要一致 | `TestClusterIsolatesFollowerAndRecovers` | PASS | 0.85s |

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

## 稳定性与复现

- 单次运行：`15/15 PASS`，`36.366s`（含线性一致性主用例 19.59s、全栈回环 1.94s）。
- P0 故障子集此前连续运行 10 次：`131.081s` PASS，无 flaky。
- 线性一致性主用例单独 `-count=3` 连续运行：`63.644s`，3 次均为 `Ok`。
- 全栈回环 4 个用例 `-count=3` 连续运行：`7.100s` PASS。
- 固定 `-seed 12345` 时，`seed_scenario_test.go` 的受害者、写入条数和探针序列可重复；
  主用例的客户端操作序列也由同一个 seed 决定。
  `meta.json` 里保存同一个 seed 和可直接执行的重跑命令。
- 失败时现场保留在 `test_logs/fault-artifacts/<TestName>-*/`：
  `meta.json`（seed、重跑命令）、`status.json`（节点状态/摘要/链路策略）、
  `events.log`、`data/node-{1,2,3}/`；还包含 `history.jsonl`、
  `porcupine-history.jsonl`（违例时含 `porcupine.html`）。成功用例默认清理，
  `MINI_ETCD_KEEP_ARTIFACTS=1` 可保留。

## 范围与诚实边界

本报告证明的是最小闭环：进程内 3 节点、定向断链/停节点、多数派可用性、
5 条安全断言、最终状态收敛，健康集群上 1 万条 put/get 历史的线性一致性，
以及明文 TCP + 真 Server 上的 Put/Get/Txn/Watch 回环。它不声称：

- 真实 `SIGKILL` 的崩溃一致性（当前 T2 是进程停止模拟，真实进程恢复待做）；
- 故障期间完整客户端历史的线性一致性（主用例是健康集群；known/unknown
  混合的故障历史仍会排除 unknown，因此不是全量历史检查）；
- 跨 key 事务、Watch 事件流的线性一致性；
- gRPC 编解码与 Follower→Leader 网络转发（全栈回环直接在 Server 层调用
  `Handle*`，转发落地之后的路径才有覆盖）；
- Watch 不丢事件、租约到期瞬间精确回收等超出文档承诺的语义。

重跑并刷新本报告：

```bash
make test-fault
make test-linearizability
make test-fullstack
go test -race -tags=fault -count=10 -timeout 10m ./test/integration/ -seed 12345
```
