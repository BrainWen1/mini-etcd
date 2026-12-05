package integration

// 安全断言收集器。
//
// 每类断言只检查“可观测、且不会误报”的条件：
//   - C-01：只把“真正提交成功”的写按 term 分组，不拿节点瞬时自称 Leader 当证据；
//   - C-06：在单个进程生命周期内采样 commit/applied/consistent，检查单调与上下界；
//   - L-03：写成功后经 ReadIndex 从其他节点读，成功的读必须看到新值；
//   - L-05：少数派上的写/线性读必须失败，不能返回本地旧数据冒充成功；
//   - S-03/C-05：quiesce 后比较 revision 与完整逻辑摘要。
//
// 这些断言服务于最小闭环，不试图证明 Raft 库内部的所有性质
// （C-02/C-03/C-04 由库保证，这里只做端到端覆盖）。

import (
	"slices"
	"testing"
	"time"

	"mini-etcd/internal/apply"
	"mini-etcd/internal/raftnode"
)

// safetyChecker 只在测试协程里使用，不需要加锁。
// last 用节点指针作 key：节点重启后会产生新的 testNode，天然表示新的
// 进程生命周期，避免把“重启后从快照索引开始”误判成 C-06 回退。
type safetyChecker struct {
	t *testing.T
	c *testCluster

	last         map[*testNode]raftnode.NodeStatus // 上次采样的节点状态
	writesByTerm map[uint64]map[uint64]struct{}    // term -> 成功提交过写的 leader ID
	writeCount   int
	sampleCount  int
}

func newSafetyChecker(c *testCluster) *safetyChecker {
	return &safetyChecker{
		t:            c.t,
		c:            c,
		last:         make(map[*testNode]raftnode.NodeStatus),
		writesByTerm: make(map[uint64]map[uint64]struct{}),
	}
}

// sample 检查 C-06 并更新每个节点的历史基线。
//
// 采样只针对当前存活节点；停掉的节点无法观测，重启后的新 testNode
// 会重新建立基线（跨重启不比较 appliedIndex，见 S-03/C-06 的文档说明）。
func (s *safetyChecker) sample() {
	s.t.Helper()

	for _, id := range s.c.activeIDs() {
		n := s.c.node(id)
		st, err := n.rn.Status()
		if err != nil {
			s.t.Fatalf("C-06 采样 node %d Status 失败: %v", id, err)
		}

		// 上下界：应用不能超过提交，提交不能超过日志末尾；
		// consistentIndex 是状态机持久化到的位置，同样不能超过提交。
		if st.AppliedIndex > st.CommitIndex {
			s.t.Fatalf("C-06 违反: node %d applied=%d > commit=%d；状态:\n%s",
				id, st.AppliedIndex, st.CommitIndex, s.c.dumpStatuses())
		}
		if st.CommitIndex > st.LastLogIndex {
			s.t.Fatalf("C-06 违反: node %d commit=%d > lastLog=%d；状态:\n%s",
				id, st.CommitIndex, st.LastLogIndex, s.c.dumpStatuses())
		}
		if st.ConsistentIndex > st.CommitIndex {
			s.t.Fatalf("C-06 违反: node %d consistent=%d > commit=%d；状态:\n%s",
				id, st.ConsistentIndex, st.CommitIndex, s.c.dumpStatuses())
		}
		if st.SnapshotIndex > st.LastLogIndex {
			s.t.Fatalf("C-06 违反: node %d snapshot=%d > lastLog=%d；状态:\n%s",
				id, st.SnapshotIndex, st.LastLogIndex, s.c.dumpStatuses())
		}

		if prev, ok := s.last[n]; ok {
			if st.CommitIndex < prev.CommitIndex {
				s.t.Fatalf("C-06 违反: node %d commit 回退 %d -> %d",
					id, prev.CommitIndex, st.CommitIndex)
			}
			if st.AppliedIndex < prev.AppliedIndex {
				s.t.Fatalf("C-06 违反: node %d applied 回退 %d -> %d",
					id, prev.AppliedIndex, st.AppliedIndex)
			}
			if st.ConsistentIndex < prev.ConsistentIndex {
				s.t.Fatalf("C-06 违反: node %d consistent 回退 %d -> %d",
					id, prev.ConsistentIndex, st.ConsistentIndex)
			}
		}
		s.last[n] = st
	}
	s.sampleCount++
}

// recordWrite 记录一次“客户端收到成功”的写。
//
// 同一 term 里出现两个不同的 leader 都成功提交，才判定 C-01 违反。
// 只记录成功提交的写，因此被隔离的旧 Leader 即使仍自称 Leader、
// 但写请求超时，不会被误判。
func (s *safetyChecker) recordWrite(leader *testNode, term uint64) {
	s.t.Helper()

	if term == 0 {
		s.t.Fatalf("C-01: leader %d 的成功写发生在 term=0", leader.id)
	}
	set := s.writesByTerm[term]
	if set == nil {
		set = make(map[uint64]struct{})
		s.writesByTerm[term] = set
	}
	for other := range set {
		if other != leader.id {
			s.t.Fatalf("C-01 违反: term=%d 同时有 leader %d 和 %d 成功提交写",
				term, other, leader.id)
		}
	}
	set[leader.id] = struct{}{}
	s.writeCount++
}

// put 提交一条成功写，并把“当前 leader 的 term”记入 C-01 证据。
//
// term 在 Propose 之前采样；场景测试里不会在单次写的过程中主动切换 Leader，
// 因此它对应这次提交所在的任期。如果写超时，put 会直接失败，不会污染证据。
func (s *safetyChecker) put(leader *testNode, key, value string) uint64 {
	s.t.Helper()

	s.sample()
	term := leader.status(s.t).Term
	target := s.c.put(leader, key, value)
	s.recordWrite(leader, term)
	s.sample()
	return target
}

// assertWriteReadable 断言 L-03：写成功后，经 ReadIndex 从指定节点读，
// 成功的读必须看到这个值。读失败会重试；在多数派健康时最终必须成功。
func (s *safetyChecker) assertWriteReadable(ids []uint64, key, want string) {
	s.t.Helper()

	for _, id := range ids {
		value, err := s.c.tryLinearRead(s.c.node(id), key, applyBudget)
		if err != nil {
			s.t.Fatalf("L-03 违反: node %d 读不到已成功写入的 %q: %v；状态:\n%s",
				id, key, err, s.c.dumpStatuses())
		}
		if value != want {
			s.t.Fatalf("L-03 违反: node %d 读到 %s=%q, want %q", id, key, value, want)
		}
	}
	s.sample()
	s.t.Logf("L-03 通过: %q 在节点 %v 上可读", key, ids)
}

// assertMinorityWriteRejected 断言 L-05 第 1 条：
// 少数派上的写不能返回成功（超时/不可用是正确行为）。
func (s *safetyChecker) assertMinorityWriteRejected(n *testNode, key, value string, timeout time.Duration) {
	s.t.Helper()

	err := s.c.proposePut(n, key, value, timeout)
	if err == nil {
		s.t.Fatalf("L-05 违反: node %d 在少数派上返回了写成功（%s=%q）", n.id, key, value)
	}
	s.sample()
	s.t.Logf("L-05 通过: node %d 的少数派写被拒绝: %v", n.id, err)
}

// assertMinorityReadRejected 断言 L-05 第 2 条：
// 少数派上的线性读不能成功，不能拿本地旧数据冒充最新数据。
func (s *safetyChecker) assertMinorityReadRejected(n *testNode, key string, timeout time.Duration) {
	s.t.Helper()

	value, err := s.c.tryLinearRead(n, key, timeout)
	if err == nil {
		s.t.Fatalf("L-05 违反: node %d 在少数派上返回了线性读成功（%s=%q）", n.id, key, value)
	}
	s.sample()
	s.t.Logf("L-05 通过: node %d 的少数派线性读被拒绝: %v", n.id, err)
}

// assertConverged 断言 S-03/C-05：所有指定节点 quiesce 后 revision、
// consistentIndex 和完整状态摘要都相同。
//
// 关键点：先 quiesce 再比较。quiesce 会写探针、等 appliedIndex 追平并
// 连续稳定 digestStableWindow，避免把“follower 还没追到”误报成状态分歧。
func (s *safetyChecker) assertConverged(ids []uint64) apply.StateDigest {
	s.t.Helper()

	digest := s.c.quiesce(ids, applyBudget)
	for _, id := range ids {
		got, err := s.c.node(id).ap.StateDigest()
		if err != nil {
			s.t.Fatalf("S-03 读取 node %d 摘要失败: %v", id, err)
		}
		if got.Revision != digest.Revision || got.Hash != digest.Hash {
			s.t.Fatalf("S-03/C-05 违反: node %d 摘要 %+v 与基准 %+v 不同", id, got, digest)
		}
	}
	s.sample()
	s.t.Logf("S-03/C-05 通过: nodes=%v revision=%d consistent=%d keys=%d hash=%s",
		ids, digest.Revision, digest.ConsistentIndex, digest.Keys, digest.Hash)
	return digest
}

// report 在每个场景结束时输出断言覆盖摘要，并确认至少记录到一次成功写。
func (s *safetyChecker) report() {
	s.t.Helper()
	s.sample()

	if s.writeCount == 0 {
		s.t.Fatal("C-01: 场景没有记录到任何成功写，断言证据不足")
	}
	terms := make([]uint64, 0, len(s.writesByTerm))
	for term := range s.writesByTerm {
		terms = append(terms, term)
	}
	slices.Sort(terms)

	for _, term := range terms {
		leaders := make([]uint64, 0, len(s.writesByTerm[term]))
		for id := range s.writesByTerm[term] {
			leaders = append(leaders, id)
		}
		slices.Sort(leaders)
		s.t.Logf("C-01 证据: term=%d successfulWriters=%v", term, leaders)
	}
	s.t.Logf("safety summary: samples=%d writes=%d terms=%d", s.sampleCount, s.writeCount, len(terms))
}
