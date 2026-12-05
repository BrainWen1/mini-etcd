package integration

// 本文件提供三节点进程内集群 harness。
//
// 设计目标：
//   - 使用真实 Raft、真实 WAL、真实 bbolt/MVCC/Applier，只把 TCP 换成 MemoryNetwork；
//   - 每个节点有独立的数据目录，互不共享存储；
//   - 在 MemoryTransport 外面包一层 faultTransport，按 (from, to) 有向链路
//     丢包、隔离、恢复，并统计发送/丢弃数量；
//   - 测试通过 RaftNode.Status() 和 Applier.StateDigest() 观察集群，
//     不依赖进程级 Prometheus 指标（多节点同进程会互相覆盖）。
//
// 这里刻意不加 build tag：当前 CI 的 `go test ./...` 会直接跑它，
// 从提交那一刻起就有回归保护。后续可以在此基础上再包一层 `make test-fault` 入口。

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"mini-etcd/internal/apply"
	"mini-etcd/internal/backend"
	"mini-etcd/internal/config"
	"mini-etcd/internal/mvcc"
	"mini-etcd/internal/raftnode"
	"mini-etcd/internal/storage"
	"mini-etcd/internal/transport"
	"mini-etcd/internal/types"

	"go.etcd.io/etcd/raft/v3/raftpb"
)

const (
	// 验收口径：Tick=20ms 时 2 秒内选出 leader。
	testTickInterval  = 20 * time.Millisecond
	testElectionTick  = 10
	testHeartbeatTick = 1

	electionBudget = 2 * time.Second
	applyBudget    = 5 * time.Second

	// 轮询间隔远小于选举超时，避免测试因为固定 sleep 而变慢或抖动。
	pollInterval = 10 * time.Millisecond

	// 所有节点对 leader 的认知必须持续一致一小段时间，才认为选举稳定，
	// 防止刚好采样到切换过程中的瞬时一致。
	leaderStableWindow = 100 * time.Millisecond

	// 摘要连续两次相同且保持这个窗口，才认为状态机已经 quiesce。
	digestStableWindow = 100 * time.Millisecond
)

// linkKey 是一条有向链路 (from -> to)。
// Raft 的 RequestVote 和 AppendEntries 在相反方向上独立，
// 因此故障注入也必须按方向记录，不能只按节点对记录。
type linkKey struct {
	from uint64
	to   uint64
}

// linkRule 描述一条有向链路上的故障行为。
// drop 用于模拟断链/隔离；duplicate 用于后续验证重复消息的幂等性。
type linkRule struct {
	drop      bool
	duplicate bool
}

// linkPolicy 是集群共享的有向链路策略表。
// 测试协程会在 Raft 运行期间随时改它，faultTransport.Send 会并发读取，
// 所以必须用 RWMutex 保护。
type linkPolicy struct {
	mu    sync.RWMutex
	rules map[linkKey]linkRule
}

func newLinkPolicy() *linkPolicy {
	return &linkPolicy{rules: make(map[linkKey]linkRule)}
}

func (p *linkPolicy) set(from, to uint64, rule linkRule) {
	p.mu.Lock()
	p.rules[linkKey{from: from, to: to}] = rule
	p.mu.Unlock()
}

func (p *linkPolicy) get(from, to uint64) linkRule {
	p.mu.RLock()
	rule := p.rules[linkKey{from: from, to: to}]
	p.mu.RUnlock()
	return rule
}

func (p *linkPolicy) cut(from, to uint64) {
	p.set(from, to, linkRule{drop: true})
}

func (p *linkPolicy) cutBoth(a, b uint64) {
	p.cut(a, b)
	p.cut(b, a)
}

func (p *linkPolicy) heal(from, to uint64) {
	p.set(from, to, linkRule{})
}

func (p *linkPolicy) healAll() {
	p.mu.Lock()
	p.rules = make(map[linkKey]linkRule)
	p.mu.Unlock()
}

// faultStats 是一个节点的传输层计数，用来确认故障确实发生在预期的方向上。
type faultStats struct {
	Attempted  uint64 // Raft 交给传输层的消息数
	Dropped    uint64 // 被链路策略丢弃的消息数
	Forwarded  uint64 // 实际交给 MemoryNetwork 的消息数（包含复制出来的副本）
	Duplicated uint64 // 额外复制出来的消息数
}

// faultTransport 包装 MemoryTransport，在消息进入共享内存总线之前做过滤。
//
// 只拦截 Send 就足够覆盖 Raft 的所有节点间通信，因为 MemoryNetwork 本身只负责
// 按 To 投递；Recv 仍然直接返回本节点的收件箱，不需要改动。
type faultTransport struct {
	*transport.MemoryTransport

	links *linkPolicy

	attempted  atomic.Uint64
	dropped    atomic.Uint64
	forwarded  atomic.Uint64
	duplicated atomic.Uint64
}

func newFaultTransport(id uint64, network *transport.MemoryNetwork, links *linkPolicy) *faultTransport {
	return &faultTransport{
		MemoryTransport: transport.NewMemoryTransport(id, network),
		links:           links,
	}
}

// Send 实现 raftnode.Transport。
//
// 必须用 m.From/m.To 查策略，而不是只用本节点 ID：消息结构里已经带有方向，
// 这样将来如果测试直接构造消息也能被正确过滤。
func (f *faultTransport) Send(msgs []raftpb.Message) {
	out := make([]raftpb.Message, 0, len(msgs))
	for _, m := range msgs {
		f.attempted.Add(1)

		rule := f.links.get(m.From, m.To)
		if rule.drop {
			f.dropped.Add(1)
			continue
		}

		out = append(out, m)
		if rule.duplicate {
			out = append(out, m)
			f.duplicated.Add(1)
		}
	}

	f.forwarded.Add(uint64(len(out)))
	f.MemoryTransport.Send(out)
}

func (f *faultTransport) stats() faultStats {
	return faultStats{
		Attempted:  f.attempted.Load(),
		Dropped:    f.dropped.Load(),
		Forwarded:  f.forwarded.Load(),
		Duplicated: f.duplicated.Load(),
	}
}

// testNode 是一个进程内 Raft 节点的完整运行时资源。
// 字段只由测试协程在启动/关闭时读写；Raft 运行期间通过 Status/Applier 观察。
type testNode struct {
	id uint64

	rn *raftnode.RaftNode
	ap *apply.Applier
	kv *mvcc.MVCC
	w  *storage.WAL
	be *backend.Backend
	ft *faultTransport

	stop     chan struct{}
	done     chan struct{}
	stopOnce sync.Once
}

func (n *testNode) status(t *testing.T) raftnode.NodeStatus {
	t.Helper()
	st, err := n.rn.Status()
	if err != nil {
		t.Fatalf("node %d Status: %v", n.id, err)
	}
	return st
}

// stopNode 按与生产 main 一致的顺序释放资源：
// 先停 Raft（避免它继续写 WAL/backend），再关传输、WAL、MVCC、bbolt。
func (n *testNode) stopNode() {
	n.stopOnce.Do(func() {
		close(n.stop)
		<-n.done
		n.ft.Close()
		_ = n.w.Close()
		_ = n.kv.Close()
		_ = n.be.Close()
	})
}

// testClusterOptions 是进程内集群的可选配置。
// 目前只有快照阈值需要按测试覆盖；零值表示使用生产默认值。
type testClusterOptions struct {
	// snapshotThreshold 覆盖 Config.SnapshotThreshold。
	// 调小它可以用几百条写入触发快照/日志压缩，不必真的写一万条。
	snapshotThreshold uint64
}

// testCluster 是共享一个 MemoryNetwork 的三节点集群。
// 每个节点仍然使用独立的 WAL/backend 目录，因此不是“共享状态机”的假集群。
type testCluster struct {
	t     *testing.T
	net   *transport.MemoryNetwork
	links *linkPolicy

	// opts 在启动节点时应用到每个节点的 Config。
	opts testClusterOptions

	peers     map[uint64]string
	grpcPeers map[uint64]string
	ids       []uint64
	nodes     map[uint64]*testNode

	dataRoot string
	// seed 是本次测试进程的故障种子；现场目录和重跑命令都从这里取值。
	seed int64
	// artifacts 负责失败现场与 events.log 生命周期。
	artifacts *artifactStore
	seq       atomic.Uint64
	closeOnce sync.Once
}

// newTestCluster 启动指定 ID 的进程内集群，使用生产默认配置。
// 地址只用于成员表内容，MemoryNetwork 实际按节点 ID 路由，不会监听端口。
func newTestCluster(t *testing.T, ids ...uint64) *testCluster {
	t.Helper()
	return newTestClusterWithOptions(t, testClusterOptions{}, ids...)
}

// newTestClusterWithOptions 启动指定 ID 的进程内集群，并允许单个测试覆盖
// 部分配置（例如把快照阈值调小，构造快照追赶场景）。
func newTestClusterWithOptions(t *testing.T, opts testClusterOptions, ids ...uint64) *testCluster {
	t.Helper()

	slices.Sort(ids)
	peers := make(map[uint64]string, len(ids))
	grpcPeers := make(map[uint64]string, len(ids))
	for _, id := range ids {
		peers[id] = fmt.Sprintf("127.0.0.1:%d", 18000+id)
		grpcPeers[id] = fmt.Sprintf("127.0.0.1:%d", 19000+id)
	}

	seed := activeTestSeed()
	// 不再使用 t.TempDir()：testing 会在测试结束时无条件删除它，
	// 失败现场就没了。artifactStore 自己管理目录，成功时删除、失败时保留。
	artifacts := newArtifactStore(t)

	c := &testCluster{
		t:         t,
		net:       transport.NewMemoryNetwork(),
		links:     newLinkPolicy(),
		opts:      opts,
		peers:     peers,
		grpcPeers: grpcPeers,
		ids:       append([]uint64(nil), ids...),
		nodes:     make(map[uint64]*testNode, len(ids)),
		dataRoot:  artifacts.dataDir,
		seed:      seed,
		artifacts: artifacts,
	}
	t.Cleanup(c.finish)
	t.Logf("故障种子 seed=%d；重跑: %s", seed, rerunCommand(t.Name(), seed))

	for _, id := range ids {
		c.startNode(id)
	}
	return c
}

// startNode 启动一个节点。WAL/backend/MVCC 都放在独立目录，
// 并复用生产 main 的“先恢复幂等表，再按需应用快照”的顺序。
func (c *testCluster) startNode(id uint64) *testNode {
	c.t.Helper()

	nodeDir := filepath.Join(c.dataRoot, fmt.Sprintf("node-%d", id))
	walDir := filepath.Join(nodeDir, "wal")
	snapDir := filepath.Join(nodeDir, "snap")
	backendDir := filepath.Join(nodeDir, "backend")
	for _, dir := range []string{walDir, snapDir, backendDir} {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			c.t.Fatalf("创建节点 %d 数据目录 %s: %v", id, dir, err)
		}
	}

	w, err := storage.OpenWAL(walDir, snapDir)
	if err != nil {
		c.t.Fatalf("node %d OpenWAL: %v", id, err)
	}
	be, err := backend.NewBackend(backendDir)
	if err != nil {
		_ = w.Close()
		c.t.Fatalf("node %d NewBackend: %v", id, err)
	}
	kv := mvcc.NewMVCC(be)
	ap := apply.NewApplier(kv)

	// 首次启动时 WAL/backend 都是空的，这段恢复逻辑不会做任何事；
	// 保留它与 main.go 一致，后续 P0-4 的同目录重启可以直接复用 harness。
	snap, err := w.LoadSnapshot()
	if err != nil {
		c.closeResources(w, kv, be)
		c.t.Fatalf("node %d LoadSnapshot: %v", id, err)
	}
	backendIndex, err := kv.GetConsistentIndex()
	if err != nil {
		c.closeResources(w, kv, be)
		c.t.Fatalf("node %d GetConsistentIndex: %v", id, err)
	}
	if snap != nil && len(snap.Data) > 0 {
		if err := ap.RestoreIdempotentFromSnapshot(snap.Data); err != nil {
			c.closeResources(w, kv, be)
			c.t.Fatalf("node %d RestoreIdempotentFromSnapshot: %v", id, err)
		}
	}
	if snap != nil && len(snap.Data) > 0 && snap.Metadata.Index > backendIndex {
		if err := ap.ApplySnapshot(*snap); err != nil {
			c.closeResources(w, kv, be)
			c.t.Fatalf("node %d ApplySnapshot: %v", id, err)
		}
	}

	// 每个节点都拿到内容相同、但彼此独立的 map：
	// 动态成员变更会修改 Transport 的地址表，共享同一个 map 会产生并发写。
	cfg := config.Default(id, maps.Clone(c.peers), maps.Clone(c.grpcPeers))
	cfg.TickInterval = testTickInterval
	cfg.ElectionTick = testElectionTick
	cfg.HeartbeatTick = testHeartbeatTick
	// 0 表示沿用 Default 里的默认阈值；NewRaftNode 也会做同样的回退。
	if c.opts.snapshotThreshold > 0 {
		cfg.SnapshotThreshold = c.opts.snapshotThreshold
	}
	cfg.WALPath = walDir
	cfg.SnapshotPath = snapDir
	cfg.BackendPath = backendDir

	ft := newFaultTransport(id, c.net, c.links)
	rn := raftnode.NewRaftNode(cfg, w, ft, ap)

	n := &testNode{
		id:   id,
		rn:   rn,
		ap:   ap,
		kv:   kv,
		w:    w,
		be:   be,
		ft:   ft,
		stop: make(chan struct{}),
		done: make(chan struct{}),
	}
	c.nodes[id] = n

	go func() {
		rn.Run(n.stop, cfg.TickInterval)
		close(n.done)
	}()
	return n
}

// closeResources 用于 startNode 失败时的局部清理，避免测试进程继续持有 bbolt 文件。
func (c *testCluster) closeResources(w *storage.WAL, kv *mvcc.MVCC, be *backend.Backend) {
	_ = w.Close()
	_ = kv.Close()
	_ = be.Close()
}

func (c *testCluster) close() {
	c.closeOnce.Do(func() {
		// 逆序关闭，和启动顺序相反。
		for i := range slices.Backward(c.ids) {
			if n := c.nodes[c.ids[i]]; n != nil {
				n.stopNode()
			}
		}
	})
}

func (c *testCluster) node(id uint64) *testNode {
	c.t.Helper()
	n := c.nodes[id]
	if n == nil {
		c.t.Fatalf("node %d 未启动", id)
	}
	return n
}

// activeIDs 返回当前还在运行的节点，保持 c.ids 的稳定顺序。
// 停掉的节点会从 c.nodes 中删成 nil，等待 leader/摘要时不能把它们算进来。
func (c *testCluster) activeIDs() []uint64 {
	ids := make([]uint64, 0, len(c.ids))
	for _, id := range c.ids {
		if c.nodes[id] != nil {
			ids = append(ids, id)
		}
	}
	return ids
}

// stop 模拟节点进程退出：先停 Raft，再关闭 WAL/backend。
// 数据目录保留，之后可以用 restart 在同一个目录上重启。
//
// 注意这是进程内 T2 的“停机”，不是 SIGKILL。WAL.Save 在 Apply 之前已经落盘，
// 所以和“已提交写已经持久化”的前提一致；真正的 kill -9 留给 P1-4 的子进程测试。
func (c *testCluster) stop(id uint64) {
	c.t.Helper()
	n := c.nodes[id]
	if n == nil {
		c.t.Fatalf("node %d 未运行，不能重复停止", id)
	}
	n.stopNode()
	c.nodes[id] = nil
}

// restart 在 stop 保留的同一数据目录上重新构造节点。
// 启动路径与 main 一致：OpenWAL 恢复日志/快照，再 RestartNode。
func (c *testCluster) restart(id uint64) *testNode {
	c.t.Helper()
	if c.nodes[id] != nil {
		c.t.Fatalf("node %d 仍在运行，不能重复启动", id)
	}
	return c.startNode(id)
}

// waitLeader 等到所有存活节点对 leader 的认知一致，并稳定 leaderStableWindow。
func (c *testCluster) waitLeader(timeout time.Duration) *testNode {
	c.t.Helper()
	return c.waitLeaderAmong(c.activeIDs(), timeout)
}

// waitLeaderAmong 只检查指定节点。分区场景里不能把被隔离的旧 Leader 算进来：
// 它可能仍然自认为 Leader，但已经没有多数派，不能提交任何日志。
func (c *testCluster) waitLeaderAmong(ids []uint64, timeout time.Duration) *testNode {
	c.t.Helper()
	if len(ids) == 0 {
		c.t.Fatal("waitLeaderAmong: 没有可检查的节点")
	}

	deadline := time.Now().Add(timeout)
	var candidate uint64
	var stableSince time.Time

	for {
		now := time.Now()
		leaderID, ok := c.agreedLeaderAmong(ids)
		if ok {
			if candidate != leaderID {
				candidate = leaderID
				stableSince = now
			} else if now.Sub(stableSince) >= leaderStableWindow {
				return c.node(candidate)
			}
		} else {
			candidate = 0
			stableSince = time.Time{}
		}

		if now.After(deadline) {
			c.t.Fatalf("节点 %v 没有在 %s 内选出稳定 leader；当前状态:\n%s",
				ids, timeout, c.dumpStatuses())
		}
		time.Sleep(pollInterval)
	}
}

// agreedLeaderAmong 检查指定节点是否都指向同一个非零 leader，
// 并且该节点的 Raft 状态确实是 Leader。
func (c *testCluster) agreedLeaderAmong(ids []uint64) (uint64, bool) {
	var leaderID uint64
	for _, id := range ids {
		n := c.nodes[id]
		if n == nil {
			return 0, false
		}
		st, err := n.rn.Status()
		if err != nil || st.LeaderID == 0 {
			return 0, false
		}
		if leaderID == 0 {
			leaderID = st.LeaderID
		} else if st.LeaderID != leaderID {
			return 0, false
		}
	}

	// 返回的 leader 必须属于本次检查的节点集合。
	// 否则在隔离 Leader 的场景里，Follower 可能还认为被隔离的旧 Leader 是
	// Leader（Status.LeaderID = 旧 Leader），但旧 Leader 根本不在 Followers
	// 子集中，不能作为“多数派已选出新 Leader”的证据。
	inIDs := false
	for _, id := range ids {
		if id == leaderID {
			inIDs = true
			break
		}
	}
	if !inIDs {
		return 0, false
	}

	leader := c.nodes[leaderID]
	if leader == nil {
		return 0, false
	}
	st, err := leader.rn.Status()
	if err != nil || st.State != "Leader" {
		return 0, false
	}
	return leaderID, true
}

// dumpStatuses 是超时时的现场快照，不修改集群状态。
func (c *testCluster) dumpStatuses() string {
	var b strings.Builder
	for _, id := range c.ids {
		n := c.nodes[id]
		if n == nil {
			fmt.Fprintf(&b, "node %d: not started\n", id)
			continue
		}
		st, err := n.rn.Status()
		if err != nil {
			fmt.Fprintf(&b, "node %d: Status error: %v\n", id, err)
			continue
		}
		fmt.Fprintf(&b,
			"node %d: state=%s term=%d leader=%d commit=%d applied=%d consistent=%d lastLog=%d snapshot=%d\n",
			id, st.State, st.Term, st.LeaderID, st.CommitIndex, st.AppliedIndex,
			st.ConsistentIndex, st.LastLogIndex, st.SnapshotIndex)
	}
	return b.String()
}

// waitMembers 等到所有存活节点都应用了包含 count 个成员的成员配置。
// 用于在写数据前确认 bootstrap 的配置日志已经落地。
func (c *testCluster) waitMembers(count int, timeout time.Duration) {
	c.t.Helper()

	deadline := time.Now().Add(timeout)
	for {
		ready := true
		for _, id := range c.activeIDs() {
			st, err := c.node(id).rn.Status()
			if err != nil || len(st.Members) != count {
				ready = false
				break
			}
		}
		if ready {
			return
		}
		if time.Now().After(deadline) {
			c.t.Fatalf("成员表未在 %s 内达到 %d 个成员；当前状态:\n%s",
				timeout, count, c.dumpStatuses())
		}
		time.Sleep(pollInterval)
	}
}

// waitApplied 等到所有指定节点的状态机都应用到 target。
// 已隔离/已停止的节点不要传进来，否则一定等到超时。
func (c *testCluster) waitApplied(ids []uint64, target uint64, timeout time.Duration) {
	c.t.Helper()

	deadline := time.Now().Add(timeout)
	for {
		all := true
		for _, id := range ids {
			st, err := c.node(id).rn.Status()
			if err != nil || st.AppliedIndex < target {
				all = false
				break
			}
		}
		if all {
			return
		}
		if time.Now().After(deadline) {
			c.t.Fatalf("节点未在 %s 内追平 appliedIndex=%d；当前状态:\n%s",
				timeout, target, c.dumpStatuses())
		}
		time.Sleep(pollInterval)
	}
}

// proposePut 提交一条真实 PUT，并只等到 Applier 通知本地应用完成。
//
// 与 put 的区别：它把超时/失败作为返回值交给调用方，供 L-05 断言“少数派不能
// 返回成功”。注意 Raft 的 Propose 只表示“已入队”，真正的成功以 waiter 为准；
// 没有多数派时这里会超时，这正是少数派应该表现出的行为。
func (c *testCluster) proposePut(n *testNode, key, value string, timeout time.Duration) error {
	c.t.Helper()
	return c.proposePutWithClientID(n, "", key, value, timeout)
}

// proposePutWithClientID 在 proposePut 的基础上携带客户端请求 ID。
//
// 这是客户端历史检查的关键：一次逻辑写的多次重试必须复用同一个
// ClientRequestID，才能让状态机的幂等表（apply.dedupClientRequest）把
// “超时后重试、但第一次其实已经提交”的重复日志去重。
//
// 注意每次尝试仍然生成新的内部 RequestID（reqID）：它只用于把本次尝试
// 和本地 Applier 的 waiter 对上，不参与跨节点幂等判定。两个 ID 的职责
// 必须分开，否则重试会覆盖上一次尝试的 waiter。
func (c *testCluster) proposePutWithClientID(n *testNode, clientRequestID, key, value string, timeout time.Duration) error {
	c.t.Helper()

	reqID := fmt.Sprintf("integration-%d", c.seq.Add(1))
	data, err := types.EncodePutCommandWithClientID(reqID, clientRequestID, key, value, 0)
	if err != nil {
		return fmt.Errorf("encode PUT: %w", err)
	}

	waiter := n.ap.RegisterWaiter(reqID)
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	if err := n.rn.Node.Propose(ctx, data); err != nil {
		n.ap.RemoveWaiter(reqID)
		return fmt.Errorf("propose PUT %q: %w", key, err)
	}

	select {
	case res := <-waiter:
		if res.Err != nil {
			return fmt.Errorf("apply PUT %q: %w", key, res.Err)
		}
		return nil
	case <-ctx.Done():
		n.ap.RemoveWaiter(reqID)
		return fmt.Errorf("PUT %q 未在 %s 内应用: %w", key, timeout, ctx.Err())
	}
}

// tryPut 在 proposePut 基础上再等到 Raft 循环推进 appliedIndex，
// 返回的索引可以作为其他节点的追平目标。
func (c *testCluster) tryPut(leader *testNode, key, value string, timeout time.Duration) (uint64, error) {
	c.t.Helper()

	before := leader.status(c.t).AppliedIndex
	if err := c.proposePut(leader, key, value, timeout); err != nil {
		return 0, err
	}

	// Applier.notifyWaiter 发生在 Apply 内部，Raft 循环要在 Apply 返回后才更新
	// RaftNode.appliedIndex；这里轮询到索引真正前进，避免采样到旧值。
	deadline := time.Now().Add(timeout)
	for {
		st := leader.status(c.t)
		if st.AppliedIndex > before {
			return st.AppliedIndex, nil
		}
		if time.Now().After(deadline) {
			return 0, fmt.Errorf("PUT %q 已通知但 appliedIndex 未前进：before=%d status=%+v",
				key, before, st)
		}
		time.Sleep(pollInterval)
	}
}

// put 是 tryPut 的测试便捷包装：失败直接终止当前测试。
func (c *testCluster) put(leader *testNode, key, value string) uint64 {
	c.t.Helper()
	target, err := c.tryPut(leader, key, value, applyBudget)
	if err != nil {
		c.t.Fatalf("%v", err)
	}
	return target
}

// waitValue 等到指定节点的 MVCC 读到期望值。
func (c *testCluster) waitValue(n *testNode, key, want string, timeout time.Duration) {
	c.t.Helper()

	deadline := time.Now().Add(timeout)
	var lastErr error
	for {
		got, err := n.kv.Get(key)
		if err == nil && got == want {
			return
		}
		if err != nil && !errors.Is(err, mvcc.ErrKeyNotFound) {
			lastErr = err
		}
		if time.Now().After(deadline) {
			c.t.Fatalf("node %d 未在 %s 内读到 %s=%q（lastErr=%v）",
				n.id, timeout, key, want, lastErr)
		}
		time.Sleep(pollInterval)
	}
}

// tryLinearRead 在指定节点上执行线性一致读：
// 先走 RaftNode.ReadIndex，等本地状态机追平读开始时已提交的全部日志，再读 MVCC。
//
// 这里不直接读本地 kv：少数派上的本地数据可能是旧的，直接读会把 L-05
// “拿旧数据冒充最新数据”的 bug 放过去。ReadIndex 失败或超时是合法的活性降级；
// 只有 ReadIndex 成功后才允许读本地状态机。
func (c *testCluster) tryLinearRead(n *testNode, key string, timeout time.Duration) (string, error) {
	c.t.Helper()

	deadline := time.Now().Add(timeout)
	var lastErr error
	for {
		remaining := time.Until(deadline)
		if remaining <= 0 {
			return "", fmt.Errorf("node %d 线性读 %q 超时（lastErr=%v）", n.id, key, lastErr)
		}

		ctx, cancel := context.WithTimeout(context.Background(), remaining)
		err := n.rn.ReadIndex(ctx)
		cancel()
		if err == nil {
			value, getErr := n.kv.Get(key)
			if getErr == nil {
				return value, nil
			}
			lastErr = getErr
		} else {
			lastErr = err
		}

		if time.Now().After(deadline) {
			return "", fmt.Errorf("node %d 线性读 %q 超时（lastErr=%v）", n.id, key, lastErr)
		}
		time.Sleep(pollInterval)
	}
}

// assertKeyAbsentFor 在一个观察窗口内持续确认 key 不存在。
// 用于证明被隔离的节点确实没有收到写入，而不是“刚好还没轮询到”。
func (c *testCluster) assertKeyAbsentFor(n *testNode, key string, window time.Duration) {
	c.t.Helper()

	deadline := time.Now().Add(window)
	for time.Now().Before(deadline) {
		got, err := n.kv.Get(key)
		switch {
		case err == nil:
			c.t.Fatalf("node %d 在被隔离期间读到了 %s=%q，说明有向链路没有真正切断", n.id, key, got)
		case errors.Is(err, mvcc.ErrKeyNotFound):
			// 符合预期，继续观察。
		default:
			c.t.Fatalf("node %d 读取 %s 失败: %v", n.id, key, err)
		}
		time.Sleep(pollInterval)
	}
}

// isolate 切断节点 id 与其他所有节点的双向链路。
func (c *testCluster) isolate(id uint64) {
	for _, other := range c.ids {
		if other == id {
			continue
		}
		c.links.cutBoth(id, other)
	}
}

func (c *testCluster) healAll() {
	c.links.healAll()
}

// followers 返回除 leader 之外的节点 ID，顺序稳定。
func (c *testCluster) followers(leaderID uint64) []uint64 {
	out := make([]uint64, 0, len(c.ids)-1)
	for _, id := range c.ids {
		if id != leaderID {
			out = append(out, id)
		}
	}
	return out
}

// waitDigestEqual 等到所有指定节点的完整逻辑状态摘要相等，并稳定一段时间。
//
// 摘要比较的是 MVCC 逻辑状态（最新值、revision、租约、成员）以及幂等表的
// key 集合与 LRU 顺序，而不是 WAL/gob 字节或幂等表缓存结果；因此不会被
// 各节点不同的历史版本、map 顺序或 Txn 重放结果干扰。
func (c *testCluster) waitDigestEqual(ids []uint64, timeout time.Duration) apply.StateDigest {
	c.t.Helper()

	deadline := time.Now().Add(timeout)
	var (
		lastKey     string
		stableSince time.Time
	)

	for {
		now := time.Now()
		d, equal, err := c.digestIfEqual(ids)
		if err == nil && equal {
			key := fmt.Sprintf("%+v", d)
			if key != lastKey {
				lastKey = key
				stableSince = now
			} else if now.Sub(stableSince) >= digestStableWindow {
				return d
			}
		} else {
			lastKey = ""
			stableSince = time.Time{}
		}

		if now.After(deadline) {
			c.t.Fatalf("节点未在 %s 内收敛；摘要:\n%s\n状态:\n%s",
				timeout, c.dumpDigests(ids), c.dumpStatuses())
		}
		time.Sleep(pollInterval)
	}
}

// digestIfEqual 返回所有节点是否得到完全相同的摘要。
// 注意 StateDigest 包含 consistentIndex：摘要相等意味着各节点已经应用到同一个日志位置。
func (c *testCluster) digestIfEqual(ids []uint64) (apply.StateDigest, bool, error) {
	var first apply.StateDigest
	for i, id := range ids {
		d, err := c.node(id).ap.StateDigest()
		if err != nil {
			return apply.StateDigest{}, false, err
		}
		if i == 0 {
			first = d
			continue
		}
		if d != first {
			return apply.StateDigest{}, false, nil
		}
	}
	return first, true, nil
}

func (c *testCluster) dumpDigests(ids []uint64) string {
	var b strings.Builder
	for _, id := range ids {
		n := c.nodes[id]
		if n == nil {
			fmt.Fprintf(&b, "node %d: not started\n", id)
			continue
		}
		d, err := n.ap.StateDigest()
		if err != nil {
			fmt.Fprintf(&b, "node %d: StateDigest error: %v\n", id, err)
			continue
		}
		fmt.Fprintf(&b, "node %d: %+v\n", id, d)
	}
	return b.String()
}
