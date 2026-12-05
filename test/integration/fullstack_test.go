package integration

// 全栈回环场景测试。
//
// 这些用例直接调用 server.Server 的 HandlePut/HandleGet/HandleTxn/Watch，
// 不经过 gRPC 编解码，但底下是真实的 TCPTransport、Raft、WAL、bbolt/MVCC：
//
//   - 写请求只发给当前 Leader（与 gRPC 层转发后的落点一致）；
//   - 读请求发给任意节点，由 Server 内部的 ReadIndex 屏障保证线性一致；
//   - Watch 在任意节点注册，事件由本节点 Applier 在 Apply 后分发；
//   - Leader 退出后，同一个逻辑请求重试到新 Leader，验证跨节点幂等。
//
// 这层测试补的是 gRPC 之外的 Server 真实路径。gRPC 的 proto 编解码和
// Follower -> Leader 网络转发不在本文件的覆盖范围内，它们由接口层测试负责。

import (
	"fmt"
	"sync"
	"testing"
	"time"

	"mini-etcd/internal/apply"
	"mini-etcd/internal/mvcc"
	"mini-etcd/internal/types"
)

// TestFullStackPutGetReadIndex 验证“写 Leader、从任意节点线性读”。
//
// 这是读己之写（read-your-writes）在全栈路径上的最小断言：
// 写通过 Leader 的 Raft 提交并等待本地 Apply；随后每个节点都调用
// HandleGet，Follower 必须先完成 ReadIndex 才能读到 v1，而不是返回
// 本地尚未追平的旧状态。
func TestFullStackPutGetReadIndex(t *testing.T) {
	c := newT3Cluster(t, 1, 2, 3)
	leader := c.waitLeader(applyBudget)
	c.waitMembers(3, applyBudget)

	if !leader.srv.IsLeader() {
		t.Fatalf("选出的节点 %d 不是 Leader", leader.id)
	}

	const (
		key   = "fullstack/read-your-writes"
		value = "v1"
	)
	if res := leader.srv.HandlePut(key, value, 0, "fullstack-ryw-1"); res.Err != nil {
		t.Fatalf("Leader %d HandlePut(%q): %v", leader.id, key, res.Err)
	}

	// 所有存活节点都要读得到。Follower 的 HandleGet 内部会先走
	// ReadIndex，因此这个循环同时覆盖了“跨节点读”和“本地追平后才返回”。
	for _, id := range c.activeIDs() {
		n := c.nodes[id]
		got, err := n.srv.HandleGet(key)
		if err != nil {
			t.Fatalf("node %d HandleGet(%q): %v", id, key, err)
		}
		if got != value {
			t.Fatalf("node %d HandleGet(%q)=%q, want %q", id, key, got, value)
		}
		t.Logf("node %d HandleGet(%q)=%q", id, key, got)
	}
}

// TestFullStackTxnCASUniqueWinner 验证 CAS 在真实 Raft 顺序下只有一个赢家。
//
// 所有竞争者用同一个 compare（key == ""）和各自的 success 分支并发调用
// HandleTxn。Raft 会把事务排成唯一顺序，状态机在 bbolt 事务里逐条评估：
// 第一条看到空值并写入自己的值，后续事务看到非空值，走 failure 分支。
//
// 断言三件事：
//  1. 恰好一个事务返回 Succeeded=true；
//  2. 所有节点最终都读到赢家写入的值；
//  3. 值已经存在后，再发同样的 CAS 必须失败，不能覆盖赢家。
func TestFullStackTxnCASUniqueWinner(t *testing.T) {
	c := newT3Cluster(t, 1, 2, 3)
	leader := c.waitLeader(applyBudget)
	c.waitMembers(3, applyBudget)

	const (
		key        = "fullstack/cas"
		contenders = 8
	)

	type outcome struct {
		index int
		res   types.Result
	}
	outcomes := make(chan outcome, contenders)

	// 用 start 作为发令枪，让所有 goroutine 尽量同时进入 HandleTxn，
	// 避免顺序执行时“第一个总是赢”的假并发。
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := range contenders {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			res := leader.srv.HandleTxn(
				[]types.Compare{{Key: key, Op: "==", Value: ""}},
				[]types.Operation{{Op: "PUT", Key: key, Value: fmt.Sprintf("winner-%d", i)}},
				nil,
				fmt.Sprintf("fullstack-cas-%d", i),
			)
			outcomes <- outcome{index: i, res: res}
		}(i)
	}
	close(start)
	wg.Wait()
	close(outcomes)

	winner := -1
	for out := range outcomes {
		if out.res.Err != nil {
			t.Fatalf("竞争者 %d HandleTxn: %v", out.index, out.res.Err)
		}
		if out.res.Succeeded {
			if winner >= 0 {
				t.Fatalf("CAS 出现多个赢家: %d 和 %d", winner, out.index)
			}
			winner = out.index
		}
	}
	if winner < 0 {
		t.Fatal("CAS 没有任何赢家")
	}

	want := fmt.Sprintf("winner-%d", winner)
	for _, id := range c.activeIDs() {
		got, err := c.nodes[id].srv.HandleGet(key)
		if err != nil {
			t.Fatalf("node %d HandleGet(%q): %v", id, key, err)
		}
		if got != want {
			t.Fatalf("node %d 读到 %q, want %q", id, got, want)
		}
	}

	// key 已经被赢家写入，第二个 CAS 必须走 failure 分支。
	late := leader.srv.HandleTxn(
		[]types.Compare{{Key: key, Op: "==", Value: ""}},
		[]types.Operation{{Op: "PUT", Key: key, Value: "late-winner"}},
		nil,
		"fullstack-cas-late",
	)
	if late.Err != nil {
		t.Fatalf("值已存在后的 CAS 返回错误: %v", late.Err)
	}
	if late.Succeeded {
		t.Fatal("值已存在后的 CAS 仍然成功，compare 语义有误")
	}

	t.Logf("CAS 唯一赢家: contender=%d value=%q", winner, want)
}

// TestFullStackWatchAcrossNodes 验证 Watch 事件能从 Leader 复制到所有节点。
//
// 在每个节点上注册精确匹配和前缀匹配两个监听器，然后只向 Leader 写一次。
// 每个节点的 Applier 在 Apply 成功后都会调用本节点 Server.NotifyWatcher，
// 因此所有节点都应收到同一个事件，且 revision 一致。
//
// 这里不断言“事件一条不丢”：通道满时 Server 会丢弃事件，这是文档承诺的
// 有界语义。测试只在节点健康、写入量很小的情况下验证事件能正常到达。
func TestFullStackWatchAcrossNodes(t *testing.T) {
	c := newT3Cluster(t, 1, 2, 3)
	leader := c.waitLeader(applyBudget)
	c.waitMembers(3, applyBudget)

	const (
		key    = "fullstack/watch/key"
		prefix = "fullstack/watch/"
		value  = "watched"
	)

	type watchers struct {
		node   *t3Node
		exact  chan mvcc.Event
		prefix chan mvcc.Event
	}
	all := make([]watchers, 0, len(c.activeIDs()))
	for _, id := range c.activeIDs() {
		n := c.nodes[id]
		w := watchers{
			node:   n,
			exact:  n.srv.Watch(key, false),
			prefix: n.srv.Watch(prefix, true),
		}
		all = append(all, w)
		// defer 的参数在语句执行时求值，因此这里捕获的是本轮具体的
		// channel，不会被后续循环覆盖。
		defer n.srv.Unwatch(key, w.exact, false)
		defer n.srv.Unwatch(prefix, w.prefix, true)
	}

	if res := leader.srv.HandlePut(key, value, 0, "fullstack-watch-1"); res.Err != nil {
		t.Fatalf("Leader %d HandlePut(%q): %v", leader.id, key, res.Err)
	}

	var firstRevision uint64
	for _, w := range all {
		ev := waitFullStackEvent(t, w.exact, applyBudget)
		if ev.Type != "PUT" || ev.Key != key || ev.Value != value {
			t.Fatalf("node %d 精确监听事件 = %+v, want PUT %s=%s",
				w.node.id, ev, key, value)
		}
		if ev.Revision == 0 {
			t.Fatalf("node %d 精确监听事件 revision=0", w.node.id)
		}
		// 同一个写入在所有节点上必须对应同一个全局 revision。
		if firstRevision == 0 {
			firstRevision = ev.Revision
		} else if ev.Revision != firstRevision {
			t.Fatalf("node %d 事件 revision=%d, 其他节点为 %d",
				w.node.id, ev.Revision, firstRevision)
		}

		pev := waitFullStackEvent(t, w.prefix, applyBudget)
		if pev.Key != key || pev.Value != value || pev.Revision == 0 {
			t.Fatalf("node %d 前缀监听事件 = %+v, want %s=%s",
				w.node.id, pev, key, value)
		}
		if pev.Revision != ev.Revision {
			t.Fatalf("node %d 精确/前缀事件 revision 不一致: %d vs %d",
				w.node.id, ev.Revision, pev.Revision)
		}
		t.Logf("node %d watch 收到 revision=%d 的 %s=%s",
			w.node.id, ev.Revision, ev.Key, ev.Value)
	}
}

// TestFullStackIdempotentRetryAfterLeaderChange 验证跨节点的幂等重试。
//
// 场景与真实的客户端重试一致：
//  1. 客户端把逻辑写（固定 client_request_id）发给旧 Leader，写入成功；
//  2. 旧 Leader 进程退出，集群在剩余节点中选出新 Leader；
//  3. 客户端并不知道第一次已经成功，带着同一个 client_request_id 重试到新 Leader；
//  4. 新 Leader 的日志里出现第二条命令，但状态机按 client_request_id 去重，
//     不会再次修改 MVCC。
//
// 判定方式：
//   - 重试返回成功（客户端看到的结果与第一次一致）；
//   - StateDigest.Revision 不变，证明业务状态没有被写第二次；
//   - StateDigest.ConsistentIndex 前进，证明重试命令确实进了 Raft 日志并被应用，
//     而不是客户端本地缓存了结果。
func TestFullStackIdempotentRetryAfterLeaderChange(t *testing.T) {
	c := newT3Cluster(t, 1, 2, 3)
	leader := c.waitLeader(applyBudget)
	c.waitMembers(3, applyBudget)

	const (
		key      = "fullstack/idempotent"
		clientID = "fullstack-idempotent-logical-1"
	)
	if res := leader.srv.HandlePut(key, "v1", 0, clientID); res.Err != nil {
		t.Fatalf("旧 Leader %d 首次 HandlePut: %v", leader.id, res.Err)
	}

	oldLeader := leader.id
	c.stop(oldLeader)
	t.Logf("已停止旧 Leader %d，等待剩余节点选主", oldLeader)

	remaining := c.activeIDs()
	if len(remaining) != 2 {
		t.Fatalf("停止旧 Leader 后存活节点数=%d, want 2", len(remaining))
	}
	newLeader := c.waitLeaderAmong(remaining, applyBudget)
	if newLeader.id == oldLeader {
		t.Fatalf("新 Leader 仍是已停止的节点 %d", oldLeader)
	}

	// 先做一次线性读，确保新 Leader 的状态机已经应用了旧 Leader 提交的写。
	// ReadIndex 会等到本地 appliedIndex 追平读开始时的 commitIndex。
	got, err := newLeader.srv.HandleGet(key)
	if err != nil {
		t.Fatalf("新 Leader %d 读取首次写入: %v", newLeader.id, err)
	}
	if got != "v1" {
		t.Fatalf("新 Leader %d 读到 %q, want v1", newLeader.id, got)
	}

	before, err := newLeader.ap.StateDigest()
	if err != nil {
		t.Fatalf("新 Leader %d 读取重试前摘要: %v", newLeader.id, err)
	}

	// 同一个逻辑请求、同一个 client_request_id，只换了目标节点。
	if res := newLeader.srv.HandlePut(key, "v2", 0, clientID); res.Err != nil {
		t.Fatalf("新 Leader %d 重试 HandlePut: %v", newLeader.id, res.Err)
	}

	// dedup 命中时 Apply 不会产生新的 MVCC revision，但这条日志仍会被
	// 计入 consistentIndex。ConsistentIndex 的推进发生在 Apply 返回之后，
	// 所以这里轮询等待，而不是在 HandlePut 返回后立即采样。
	after := waitFullStackConsistentIndex(t, newLeader, before.ConsistentIndex, applyBudget)

	if after.Revision != before.Revision {
		t.Fatalf("幂等重试推进了 revision: before=%d after=%d",
			before.Revision, after.Revision)
	}
	if after.ConsistentIndex <= before.ConsistentIndex {
		t.Fatalf("幂等重试没有推进 consistentIndex: before=%d after=%d",
			before.ConsistentIndex, after.ConsistentIndex)
	}

	// 所有存活节点都必须仍然读到第一次写入的值。
	for _, id := range c.activeIDs() {
		got, err := c.nodes[id].srv.HandleGet(key)
		if err != nil {
			t.Fatalf("node %d HandleGet(%q): %v", id, key, err)
		}
		if got != "v1" {
			t.Fatalf("node %d 读到 %q, want v1（重试不应覆盖首次写入）", id, got)
		}
	}

	t.Logf("跨节点幂等重试通过: oldLeader=%d newLeader=%d revision=%d consistentIndex=%d->%d",
		oldLeader, newLeader.id, after.Revision, before.ConsistentIndex, after.ConsistentIndex)
}

// waitFullStackEvent 等待一个 Watch 事件。
// 超时说明事件没有在预算内到达，直接让测试失败并打印节点现场。
func waitFullStackEvent(t *testing.T, ch <-chan mvcc.Event, timeout time.Duration) mvcc.Event {
	t.Helper()
	select {
	case ev, ok := <-ch:
		if !ok {
			t.Fatal("Watch channel 被提前关闭")
		}
		return ev
	case <-time.After(timeout):
		t.Fatalf("未在 %s 内收到 Watch 事件", timeout)
		return mvcc.Event{}
	}
}

// waitFullStackConsistentIndex 轮询状态机摘要，直到 consistentIndex 超过
// 给定值。返回最终的摘要，供调用方继续断言 revision 等字段。
func waitFullStackConsistentIndex(t *testing.T, n *t3Node, greaterThan uint64, timeout time.Duration) apply.StateDigest {
	t.Helper()

	deadline := time.Now().Add(timeout)
	for {
		d, err := n.ap.StateDigest()
		if err != nil {
			t.Fatalf("node %d StateDigest: %v", n.id, err)
		}
		if d.ConsistentIndex > greaterThan {
			return d
		}
		if time.Now().After(deadline) {
			t.Fatalf("node %d consistentIndex 未在 %s 内超过 %d（当前 %d）",
				n.id, timeout, greaterThan, d.ConsistentIndex)
		}
		time.Sleep(pollInterval)
	}
}
