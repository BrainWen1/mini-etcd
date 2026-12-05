package integration

// 全栈回环 harness：明文 TCP + 真 Server。
//
// 与 harness_test.go 的进程内 MemoryNetwork 集群相比，这一层刻意把
// Transport 换成真实的 TCPTransport，并组装完整的 server.Server：
//
//	TCPTransport（真实监听/拨号）
//	  -> RaftNode（真实 Raft 循环、WAL、ReadIndex）
//	  -> Applier / MVCC / bbolt（真实状态机）
//	  -> Server（HandlePut/HandleGet/HandleTxn/Watch 等真实 API 实现）
//
// 测试直接调用 Server 的方法，不经过 gRPC 编解码。这样能覆盖客户端与
// 状态机之间除 gRPC 之外的真实路径：TCP 建连、日志复制、ReadIndex 跨
// 节点读、Watch 事件分发，以及 Leader 切换后的重试。
//
// 每个节点仍然使用独立的数据目录和独立的 WAL/bbolt，不是共享状态机的假集群。
// 测试成功时现场自动清理；失败时保留 meta.json、status.json、events.log
// 和各节点数据目录，便于复现。

import (
	"encoding/json"
	"fmt"
	"maps"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"sync"
	"testing"
	"time"

	"mini-etcd/internal/apply"
	"mini-etcd/internal/backend"
	"mini-etcd/internal/config"
	"mini-etcd/internal/mvcc"
	"mini-etcd/internal/server"
	"mini-etcd/internal/storage"
	"mini-etcd/internal/transport"
)

// t3Node 是一个真实 TCP 节点的完整运行时资源。
//
// 这里直接持有 Server 里的各个组件，原因有两个：
//   - 测试需要读取 Applier 的状态摘要，判断幂等重试是否推进了 revision；
//   - 关闭时必须先停 Raft 循环，再关闭 Transport/WAL/bbolt，
//     否则 Raft goroutine 可能在资源关闭后继续写盘。
type t3Node struct {
	id uint64

	srv   *server.Server
	ap    *apply.Applier
	kv    *mvcc.MVCC
	w     *storage.WAL
	be    *backend.Backend
	trans *transport.TCPTransport

	// stop/done 由 harness 自己管理，而不是直接用 Server.Start。
	// Server.Start 内部启动的 goroutine 没有可等待的退出信号；测试需要在
	// 关闭 WAL/bbolt 之前确认 Raft 循环已经退出。
	stop     chan struct{}
	done     chan struct{}
	stopOnce sync.Once
}

// isRunning 用于过滤已经停止的节点。
// stop 在 stopNode 里最先关闭，因此它比 done 更早反映“节点已不可用”。
func (n *t3Node) isRunning() bool {
	select {
	case <-n.stop:
		return false
	default:
		return true
	}
}

// stopNode 按与生产 main 一致的顺序释放资源：
// 先停 Raft 循环，再停 Transport/MVCC，最后关闭 WAL 和 bbolt。
//
// 注意 Server.Stop 会关闭它内部的 stopc、Transport 和 MVCC，但它不会等待
// Raft 循环退出。这里的 stop/done 就是为了补上这个等待，避免测试结束时
// 出现“Raft 还在写 WAL，测试已经把 WAL 关掉”的竞态。
func (n *t3Node) stopNode() {
	n.stopOnce.Do(func() {
		close(n.stop)
		<-n.done
		n.srv.Stop()
		_ = n.w.Close()
		_ = n.be.Close()
	})
}

// t3Cluster 是一组使用真实 TCP 互联的 Server 节点。
type t3Cluster struct {
	t *testing.T

	// peers 是 Raft 地址，grpcPeers 只用于成员上下文；全栈回环测试不启动
	// gRPC 服务，因此 grpcPeers 里的地址不会被拨号。
	peers     map[uint64]string
	grpcPeers map[uint64]string
	ids       []uint64
	nodes     map[uint64]*t3Node

	// reservations 保存尚未被 TCPTransport 接管的监听器。
	// 先占住端口再组装配置，避免三个节点在配置阶段拿到互相冲突的地址。
	reservations map[uint64]net.Listener

	dataRoot  string
	seed      int64
	artifacts *artifactStore
	closeOnce sync.Once
}

// newT3Cluster 启动指定 ID 的全栈 TCP 集群。
//
// 启动顺序：
//  1. 为每个节点预留一个 127.0.0.1 的临时端口，得到最终地址；
//  2. 用这些地址构造完全相同的 Peers/GRPCPeers 配置；
//  3. 逐个关闭端口预留并创建真实 TCPTransport；
//  4. 组装 Server、注册 Watch notifier，再启动 Raft 循环。
func newT3Cluster(t *testing.T, ids ...uint64) *t3Cluster {
	t.Helper()

	slices.Sort(ids)
	addrs, reservations, err := reserveLoopbackAddresses(ids)
	if err != nil {
		t.Fatalf("预留 TCP 端口失败: %v", err)
	}

	peers := make(map[uint64]string, len(ids))
	grpcPeers := make(map[uint64]string, len(ids))
	for _, id := range ids {
		peers[id] = addrs[id]
		// 仅用于成员上下文的可读地址；本测试不启动 gRPC，不会真的连接。
		grpcPeers[id] = fmt.Sprintf("127.0.0.1:%d", 19000+id)
	}

	seed := activeTestSeed()
	artifacts := newArtifactStore(t)
	c := &t3Cluster{
		t:            t,
		peers:        peers,
		grpcPeers:    grpcPeers,
		ids:          append([]uint64(nil), ids...),
		nodes:        make(map[uint64]*t3Node, len(ids)),
		reservations: reservations,
		dataRoot:     artifacts.dataDir,
		seed:         seed,
		artifacts:    artifacts,
	}
	t.Cleanup(c.finish)
	t.Logf("全栈回环集群: nodes=%v seed=%d；重跑: %s",
		c.ids, seed, rerunCommand(t.Name(), seed))

	for _, id := range ids {
		c.startNode(id)
	}
	return c
}

// reserveLoopbackAddresses 逐个监听 127.0.0.1:0，取得系统分配的端口后
// 保留监听器，直到对应节点真正开始监听前才关闭。
//
// 不能只监听后立即关闭再让三个节点并发去 bind：端口在“关闭-重新绑定”
// 之间可能被其他进程抢走。保留到 startNode 里再释放，可以把窗口缩到最小。
func reserveLoopbackAddresses(ids []uint64) (map[uint64]string, map[uint64]net.Listener, error) {
	addrs := make(map[uint64]string, len(ids))
	listeners := make(map[uint64]net.Listener, len(ids))

	for _, id := range ids {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			for _, opened := range listeners {
				_ = opened.Close()
			}
			return nil, nil, fmt.Errorf("node %d: %w", id, err)
		}
		addrs[id] = ln.Addr().String()
		listeners[id] = ln
	}
	return addrs, listeners, nil
}

// startNode 创建一个真实 TCP 节点并启动 Raft 循环。
//
// 数据目录结构与生产 main 一致：wal/snap/backend 分开，避免不同组件的
// 文件互相覆盖。这里不复用 P0 harness 的 startNode，因为后者把 Transport
// 固定成了 MemoryTransport，无法覆盖 TCP 建连和跨节点 ReadIndex 的真实路径。
func (c *t3Cluster) startNode(id uint64) *t3Node {
	c.t.Helper()

	// 释放本节点的端口预留，紧接着让 NewTCPTransport 监听同一地址。
	if ln := c.reservations[id]; ln != nil {
		if err := ln.Close(); err != nil {
			c.t.Fatalf("释放 node %d 的端口预留失败: %v", id, err)
		}
		delete(c.reservations, id)
	}

	nodeDir := filepath.Join(c.dataRoot, fmt.Sprintf("node-%d", id))
	walDir := filepath.Join(nodeDir, "wal")
	snapDir := filepath.Join(nodeDir, "snap")
	backendDir := filepath.Join(nodeDir, "backend")
	for _, dir := range []string{walDir, snapDir, backendDir} {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			c.t.Fatalf("创建 node %d 数据目录 %s: %v", id, dir, err)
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

	// 每个节点拿到独立 map：动态成员变更会修改 Transport 的地址表，
	// 共享同一个 map 会产生并发写。
	cfg := config.Default(id, maps.Clone(c.peers), maps.Clone(c.grpcPeers))
	cfg.TickInterval = testTickInterval
	cfg.ElectionTick = testElectionTick
	cfg.HeartbeatTick = testHeartbeatTick
	cfg.WALPath = walDir
	cfg.SnapshotPath = snapDir
	cfg.BackendPath = backendDir
	cfg.ListenAddr = c.peers[id]

	// 全栈回环测试使用明文 TCP：三个证书路径都清空，LoadTLSConfig
	// 会返回 (nil, nil)，NewTCPTransport 退化为普通 net.Listen/Dial。
	// 这样测试不需要维护一套测试证书，也更容易观察裸 TCP 行为。
	cfg.CertFile = ""
	cfg.KeyFile = ""
	cfg.CAFile = ""

	trans, err := transport.NewTCPTransport(cfg)
	if err != nil {
		_ = kv.Close()
		_ = be.Close()
		_ = w.Close()
		c.t.Fatalf("node %d NewTCPTransport: %v", id, err)
	}

	srv := server.NewServer(cfg, w, trans, ap, kv)
	// Watch 事件由 Applier 在 Apply 成功后回调 Server.NotifyWatcher。
	// 必须在 Raft 循环启动前注册，否则第一批日志的 Watch 事件会丢失。
	ap.SetNotifier(srv)

	stop := make(chan struct{})
	done := make(chan struct{})
	go func() {
		srv.Rn.Run(stop, cfg.TickInterval)
		close(done)
	}()

	n := &t3Node{
		id:    id,
		srv:   srv,
		ap:    ap,
		kv:    kv,
		w:     w,
		be:    be,
		trans: trans,
		stop:  stop,
		done:  done,
	}
	c.nodes[id] = n
	return n
}

// stop 停止单个节点。用于模拟 Leader 进程退出，让客户端重试落到别的节点。
func (c *t3Cluster) stop(id uint64) {
	c.t.Helper()
	n := c.nodes[id]
	if n == nil {
		c.t.Fatalf("node %d 不存在，不能停止", id)
	}
	if !n.isRunning() {
		c.t.Fatalf("node %d 已经停止，不能重复停止", id)
	}
	n.stopNode()
}

func (c *t3Cluster) close() {
	c.closeOnce.Do(func() {
		for i := range slices.Backward(c.ids) {
			if n := c.nodes[c.ids[i]]; n != nil {
				n.stopNode()
			}
		}
	})
}

// activeIDs 返回还在运行的节点，保持 c.ids 的稳定顺序。
// 停掉 Leader 后，等待新 Leader 时不能把旧 Leader 算进来。
func (c *t3Cluster) activeIDs() []uint64 {
	out := make([]uint64, 0, len(c.ids))
	for _, id := range c.ids {
		if n := c.nodes[id]; n != nil && n.isRunning() {
			out = append(out, id)
		}
	}
	return out
}

// waitLeader 等到所有存活节点对 Leader 的认知一致，并稳定一小段时间。
func (c *t3Cluster) waitLeader(timeout time.Duration) *t3Node {
	c.t.Helper()
	return c.waitLeaderAmong(c.activeIDs(), timeout)
}

// waitLeaderAmong 只检查指定节点。停止旧 Leader 后，旧节点的状态已经不可读，
// 必须用一个明确的子集判断“多数派已经选出新 Leader”。
func (c *t3Cluster) waitLeaderAmong(ids []uint64, timeout time.Duration) *t3Node {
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
				return c.nodes[candidate]
			}
		} else {
			candidate = 0
			stableSince = time.Time{}
		}

		if now.After(deadline) {
			c.t.Fatalf("节点 %v 没有在 %s 内选出稳定 Leader；当前状态:\n%s",
				ids, timeout, c.dumpStatuses())
		}
		time.Sleep(pollInterval)
	}
}

// agreedLeaderAmong 检查指定节点是否都指向同一个非零 Leader，
// 并且该节点的 Raft 状态确实是 Leader。
func (c *t3Cluster) agreedLeaderAmong(ids []uint64) (uint64, bool) {
	var leaderID uint64
	for _, id := range ids {
		n := c.nodes[id]
		if n == nil || !n.isRunning() {
			return 0, false
		}
		st, err := n.srv.Rn.Status()
		if err != nil || st.LeaderID == 0 {
			return 0, false
		}
		if leaderID == 0 {
			leaderID = st.LeaderID
		} else if st.LeaderID != leaderID {
			return 0, false
		}
	}

	if !slices.Contains(ids, leaderID) {
		return 0, false
	}

	leader := c.nodes[leaderID]
	if leader == nil || !leader.isRunning() {
		return 0, false
	}
	st, err := leader.srv.Rn.Status()
	if err != nil || st.State != "Leader" {
		return 0, false
	}
	return leaderID, true
}

// waitMembers 等到所有存活节点都应用了包含 count 个成员的成员配置。
// bootstrap 的配置日志早于业务数据提交，写之前先确认它就绪，避免把
// “成员表还没应用”误判成业务路径问题。
func (c *t3Cluster) waitMembers(count int, timeout time.Duration) {
	c.t.Helper()

	deadline := time.Now().Add(timeout)
	for {
		ready := true
		for _, id := range c.activeIDs() {
			st, err := c.nodes[id].srv.Rn.Status()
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

// dumpStatuses 是超时时的现场快照，不修改集群状态。
func (c *t3Cluster) dumpStatuses() string {
	var b []byte
	for _, id := range c.ids {
		n := c.nodes[id]
		if n == nil || !n.isRunning() {
			b = append(b, fmt.Sprintf("node %d: not running\n", id)...)
			continue
		}
		st, err := n.srv.Rn.Status()
		if err != nil {
			b = append(b, fmt.Sprintf("node %d: Status error: %v\n", id, err)...)
			continue
		}
		b = append(b, fmt.Sprintf(
			"node %d: state=%s term=%d leader=%d commit=%d applied=%d consistent=%d lastLog=%d snapshot=%d\n",
			id, st.State, st.Term, st.LeaderID, st.CommitIndex, st.AppliedIndex,
			st.ConsistentIndex, st.LastLogIndex, st.SnapshotIndex)...)
	}
	return string(b)
}

// dumpArtifacts 在节点仍运行时抓取现场。
// 失败时先把状态写盘，再关闭节点；关闭后 Status/StateDigest 都不可读，
// 但数据目录会原样保留。
func (c *t3Cluster) dumpArtifacts(reason string) {
	t := c.t
	t.Helper()

	now := time.Now()
	meta := metaArtifact{
		Test:      t.Name(),
		Seed:      c.seed,
		Rerun:     rerunCommand(t.Name(), c.seed),
		StartedAt: c.artifacts.started.Format(time.RFC3339Nano),
		FailedAt:  now.Format(time.RFC3339Nano),
		GoVersion: runtime.Version(),
		GOOS:      runtime.GOOS,
		GOARCH:    runtime.GOARCH,
		DataDir:   c.artifacts.dataDir,
		Reason:    reason,
	}

	status := statusArtifact{
		Test:     t.Name(),
		Seed:     c.seed,
		Reason:   reason,
		Captured: now.Format(time.RFC3339Nano),
		Nodes:    make([]nodeArtifact, 0, len(c.ids)),
	}

	for _, id := range c.ids {
		node := nodeArtifact{
			ID:      id,
			DataDir: filepath.Join(c.artifacts.dataDir, fmt.Sprintf("node-%d", id)),
		}
		n := c.nodes[id]
		if n == nil || !n.isRunning() {
			status.Nodes = append(status.Nodes, node)
			continue
		}
		node.Running = true
		if st, err := n.srv.Rn.Status(); err != nil {
			node.StatusError = err.Error()
		} else {
			node.Status = &st
		}
		if d, err := n.ap.StateDigest(); err != nil {
			node.DigestError = err.Error()
		} else {
			node.Digest = &d
		}
		status.Nodes = append(status.Nodes, node)
	}

	writeJSON := func(name string, v any) {
		path := filepath.Join(c.artifacts.dir, name)
		data, err := json.MarshalIndent(v, "", "  ")
		if err != nil {
			t.Logf("全栈现场 %s 序列化失败: %v", name, err)
			return
		}
		if err := os.WriteFile(path, append(data, '\n'), 0o644); err != nil {
			t.Logf("全栈现场 %s 写入失败: %v", name, err)
		}
	}
	writeJSON("meta.json", meta)
	writeJSON("status.json", status)
}

// finish 与 testCluster.finish 保持同样的现场策略：
// 失败保留，成功默认删除；MINI_ETCD_KEEP_ARTIFACTS=1 时成功也保留。
func (c *t3Cluster) finish() {
	failed := c.t.Failed()
	if failed {
		c.dumpArtifacts("全栈回环测试失败，抓取最终状态")
	}

	// 启动中途失败时，可能还有节点没来得及接管端口预留。
	for id, ln := range c.reservations {
		_ = ln.Close()
		delete(c.reservations, id)
	}

	c.close()
	c.artifacts.restoreLog()

	if failed {
		c.t.Logf("全栈现场已保存: %s", c.artifacts.dir)
		c.t.Logf("重跑命令: %s", rerunCommand(c.t.Name(), c.seed))
		return
	}
	if keepOnSuccess() {
		c.t.Logf("测试通过，按要求保留全栈现场: %s", c.artifacts.dir)
		return
	}
	if err := os.RemoveAll(c.artifacts.dir); err != nil {
		c.t.Logf("清理全栈现场 %s 失败: %v", c.artifacts.dir, err)
	}
}
