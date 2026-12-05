package integration

// 验收测试：
//   1. 三节点在 Tick=20ms 下 2 秒内选出稳定 leader；
//   2. faultTransport 能精确切断任意一条有向链路，反方向与恢复行为可控；
//   3. 真实三节点集群中隔离一个 follower 后，多数派仍可提交；恢复链路后
//      被隔离节点能追平，并用逻辑摘要验证三节点状态一致。
//
// 可视化：go test -race -count=1 -v ./test/integration/
//
import (
	"testing"
	"time"

	"mini-etcd/internal/transport"

	"go.etcd.io/etcd/raft/v3/raftpb"
)

// TestClusterElectsLeaderWithinBudget 验证最小闭环的第一条：集群能正常选主。
func TestClusterElectsLeaderWithinBudget(t *testing.T) {
	start := time.Now()
	c := newTestCluster(t, 1, 2, 3)

	leader := c.waitLeader(electionBudget)
	elapsed := time.Since(start)
	if elapsed > electionBudget {
		t.Fatalf("选主耗时 %s，超过 P0-3 的 %s 预算", elapsed, electionBudget)
	}

	// leader 自己的视图必须自洽：状态为 Leader，且认为 leader 是自己。
	st := leader.status(t)
	if st.ID != leader.id {
		t.Fatalf("leader status ID = %d, want %d", st.ID, leader.id)
	}
	if st.State != "Leader" {
		t.Fatalf("leader state = %q, want Leader", st.State)
	}
	if st.LeaderID != leader.id {
		t.Fatalf("leader 的 LeaderID = %d, want %d", st.LeaderID, leader.id)
	}
	if st.Term == 0 {
		t.Fatal("leader term = 0, want > 0")
	}

	// 等三个节点都应用完 bootstrap 的成员配置。这里把“选主”和“成员表就绪”
	// 分开断言：leader 可以先选出来，但成员日志未必已经在每个节点上 apply。
	deadline := time.Now().Add(applyBudget)
	for {
		ready := true
		for _, id := range c.ids {
			ns := c.node(id).status(t)
			if len(ns.Members) != 3 {
				ready = false
				break
			}
			if ns.LeaderID != leader.id {
				t.Fatalf("node %d 的 LeaderID = %d, want %d；状态:\n%s",
					id, ns.LeaderID, leader.id, c.dumpStatuses())
			}
		}
		if ready {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("成员表未在 %s 内就绪；状态:\n%s", applyBudget, c.dumpStatuses())
		}
		time.Sleep(pollInterval)
	}

	t.Logf("leader=%d term=%d election=%s", leader.id, st.Term, elapsed)
	for _, id := range c.ids {
		ns := c.node(id).status(t)
		t.Logf("node %d: state=%s term=%d leader=%d commit=%d applied=%d members=%d",
			id, ns.State, ns.Term, ns.LeaderID, ns.CommitIndex, ns.AppliedIndex, len(ns.Members))
	}
}

// TestFaultTransportCutsDirectedLink 是 faultTransport 的确定性单测。
// 不启动 Raft，直接验证 (from, to) 方向矩阵与恢复语义。
func TestFaultTransportCutsDirectedLink(t *testing.T) {
	network := transport.NewMemoryNetwork()
	links := newLinkPolicy()
	sender := newFaultTransport(1, network, links)
	receiver := transport.NewMemoryTransport(2, network)
	defer sender.Close()
	defer receiver.Close()

	msg := raftpb.Message{
		Type: raftpb.MsgHeartbeat,
		From: 1,
		To:   2,
		Term: 1,
	}
	send := func() {
		sender.Send([]raftpb.Message{msg})
	}
	recvOne := func(timeout time.Duration) (raftpb.Message, bool) {
		select {
		case m := <-receiver.Recv():
			return m, true
		case <-time.After(timeout):
			return raftpb.Message{}, false
		}
	}

	// 1. 默认链路通畅。
	send()
	if m, ok := recvOne(time.Second); !ok || m.From != 1 || m.To != 2 {
		t.Fatalf("默认链路没有收到消息: got=%+v ok=%v", m, ok)
	}

	// 2. 切断 1 -> 2：只影响这个方向，消息必须被 faultTransport 丢弃。
	links.cut(1, 2)
	send()
	if m, ok := recvOne(100 * time.Millisecond); ok {
		t.Fatalf("1 -> 2 已切断，却仍收到消息: %+v", m)
	}

	// 3. 恢复 1 -> 2，但切断反方向 2 -> 1；1 -> 2 必须恢复。
	links.heal(1, 2)
	links.cut(2, 1)
	send()
	if m, ok := recvOne(time.Second); !ok || m.From != 1 || m.To != 2 {
		t.Fatalf("恢复 1 -> 2 后仍收不到消息: got=%+v ok=%v", m, ok)
	}

	// 4. 重复策略：一条消息变成两条，用来覆盖后续幂等性测试需要的注入能力。
	links.heal(2, 1)
	links.set(1, 2, linkRule{duplicate: true})
	send()
	got := make([]raftpb.Message, 0, 2)
	deadline := time.After(time.Second)
	for len(got) < 2 {
		select {
		case m := <-receiver.Recv():
			got = append(got, m)
		case <-deadline:
			t.Fatalf("duplicate 策略只收到 %d 条消息，want 2", len(got))
		}
	}
	// raftpb.Message 含 slice 字段，不能用 != 比较；重复注入只是复制同一个值，
	// 这里核对标识消息的关键字段即可。
	if got[0].Type != got[1].Type || got[0].From != got[1].From ||
		got[0].To != got[1].To || got[0].Term != got[1].Term {
		t.Fatalf("重复消息内容不一致: %+v vs %+v", got[0], got[1])
	}

	// 精确核对过滤计数：4 次 Send、1 次丢弃、1 次额外复制。
	stats := sender.stats()
	want := faultStats{Attempted: 4, Dropped: 1, Forwarded: 4, Duplicated: 1}
	if stats != want {
		t.Fatalf("faultTransport stats = %+v, want %+v", stats, want)
	}
}

// TestClusterIsolatesFollowerAndRecovers 覆盖 P0-3 的核心执行路径：
// 真实 Raft 集群、定向隔离、多数派继续提交、链路恢复后状态收敛。
func TestClusterIsolatesFollowerAndRecovers(t *testing.T) {
	c := newTestCluster(t, 1, 2, 3)
	leader := c.waitLeader(electionBudget)

	followers := c.followers(leader.id)
	victimID, peerID := followers[0], followers[1]

	// 先写一条基线，确保三个节点的状态机都从同一个位置开始。
	baseTarget := c.put(leader, "before-isolation", "1")
	c.waitApplied(c.ids, baseTarget, applyBudget)
	for _, id := range c.ids {
		c.waitValue(c.node(id), "before-isolation", "1", applyBudget)
	}
	c.waitDigestEqual(c.ids, applyBudget)

	// 隔离一个 follower：切断它与另外两个节点的所有有向链路。
	// leader 仍然拥有 2/3 多数派，写入必须继续成功。
	c.isolate(victimID)

	duringTarget := c.put(leader, "during-isolation", "2")
	c.waitApplied([]uint64{leader.id, peerID}, duringTarget, applyBudget)
	c.waitValue(c.node(leader.id), "during-isolation", "2", applyBudget)
	c.waitValue(c.node(peerID), "during-isolation", "2", applyBudget)

	// 被隔离节点不能看到这条写入。连续观察 200ms，覆盖多个心跳周期，
	// 避免只采样一次造成“刚好还没收到”的假阳性。
	c.assertKeyAbsentFor(c.node(victimID), "during-isolation", 200*time.Millisecond)

	victimStatus := c.node(victimID).status(t)
	if victimStatus.AppliedIndex >= duringTarget {
		t.Fatalf("被隔离节点 appliedIndex=%d 已达到写入索引 %d，隔离没有生效；状态:\n%s",
			victimStatus.AppliedIndex, duringTarget, c.dumpStatuses())
	}
	if dropped := leader.ft.stats().Dropped; dropped == 0 {
		t.Fatal("leader 没有丢弃任何发往被隔离节点的消息，faultTransport 可能未生效")
	}
	t.Logf("隔离期间: leader=%d victim=%d target=%d victimApplied=%d leaderDropped=%d",
		leader.id, victimID, duringTarget, victimStatus.AppliedIndex, leader.ft.stats().Dropped)

	// 恢复链路。被隔离节点在隔离期间可能发起过选举，term 可能比当前 leader 高；
	// 这里不做“原 leader 必须继续是 leader”的断言，只要求集群最终收敛。
	c.healAll()

	c.waitApplied(c.ids, duringTarget, applyBudget)
	for _, id := range c.ids {
		c.waitValue(c.node(id), "during-isolation", "2", applyBudget)
	}
	digest := c.waitDigestEqual(c.ids, applyBudget)

	// 摘要相等 + 索引一致，说明三个节点已经收敛到同一逻辑状态。
	for _, id := range c.ids {
		st := c.node(id).status(t)
		if st.AppliedIndex < duringTarget {
			t.Fatalf("node %d appliedIndex=%d < target=%d", id, st.AppliedIndex, duringTarget)
		}
		t.Logf("恢复后 node %d: leader=%d commit=%d applied=%d digest=%s",
			id, st.LeaderID, st.CommitIndex, st.AppliedIndex, digest.Hash)
	}
}
