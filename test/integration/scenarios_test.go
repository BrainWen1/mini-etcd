package integration

// 4 个核心故障场景。
//
// 每个场景都复用同一套 harness 和 safetyChecker：
//   S1 停 Follower；
//   S2 杀 Leader 后在同一目录重启；
//   S3 把 Leader 隔离到少数派；
//   S4 对称分区（隔离一个 Follower）后恢复收敛。
//
// 断言与 docs/consistency-invariants.md 的编号对应：
//   C-01、C-06、L-03、L-05、S-03/C-05。

import (
	"testing"
	"time"
)

// minorityBudget 是少数派请求的观察窗口。
// 它必须覆盖至少一个选举超时（200–400ms），但不需要等到生产 ReadIndex 的 5s 总超时：
// 这里用 context 主动截断，验证的是“窗口内没有假成功”，不是等待库的默认超时。
const minorityBudget = 800 * time.Millisecond

// startReadyCluster 启动三节点集群，等到稳定 leader 和成员表就绪。
func startReadyCluster(t *testing.T) (*testCluster, *testNode) {
	t.Helper()

	c := newTestCluster(t, 1, 2, 3)
	leader := c.waitLeader(electionBudget)
	c.waitMembers(3, applyBudget)
	return c, leader
}

// TestScenarioStopFollower 覆盖“停 Follower”：
// 少数派侧减少一个节点后，剩余多数派仍能提交；重启该节点后能从 Leader 追平。
func TestScenarioStopFollower(t *testing.T) {
	c, leader := startReadyCluster(t)
	s := newSafetyChecker(c)

	followers := c.followers(leader.id)
	victimID, peerID := followers[0], followers[1]

	// 先写一条基线，并确保三个节点都已应用。
	baseTarget := s.put(leader, "s1-baseline", "0")
	c.waitApplied(c.ids, baseTarget, applyBudget)
	s.assertWriteReadable(c.ids, "s1-baseline", "0")
	s.assertConverged(c.ids)

	// 停掉一个 Follower；Leader + 另一个 Follower 仍是多数派。
	c.stop(victimID)
	s.sample()

	target := s.put(leader, "s1-after-stop", "1")
	c.waitApplied([]uint64{leader.id, peerID}, target, applyBudget)
	s.assertWriteReadable([]uint64{leader.id, peerID}, "s1-after-stop", "1")
	s.assertWriteReadable([]uint64{leader.id, peerID}, "s1-baseline", "0")
	s.sample()

	t.Logf("停 Follower 后: leader=%d victim=%d target=%d", leader.id, victimID, target)

	// 同目录重启，等待它从 Leader 追平。重启后的节点必须能读到停服前的写。
	restarted := c.restart(victimID)
	c.waitApplied(c.ids, target, applyBudget)
	c.waitValue(restarted, "s1-baseline", "0", applyBudget)
	c.waitValue(restarted, "s1-after-stop", "1", applyBudget)
	s.assertWriteReadable([]uint64{restarted.id}, "s1-baseline", "0")
	s.assertWriteReadable([]uint64{restarted.id}, "s1-after-stop", "1")
	s.assertConverged(c.ids)

	s.report()
}

// TestScenarioRestartLeaderSameDir 覆盖“杀 Leader 后重启同目录”：
// 新 Leader 在更高 term 接管并继续提交；旧 Leader 重启后从 WAL/快照恢复并追平。
func TestScenarioRestartLeaderSameDir(t *testing.T) {
	c, leader := startReadyCluster(t)
	s := newSafetyChecker(c)

	oldID := leader.id
	oldTerm := leader.status(t).Term

	beforeTarget := s.put(leader, "s2-before-kill", "before")
	c.waitApplied(c.ids, beforeTarget, applyBudget)
	s.assertWriteReadable(c.ids, "s2-before-kill", "before")
	s.assertConverged(c.ids)

	// 停掉 Leader。剩下的两个节点构成多数派，必须重新选主。
	c.stop(oldID)
	s.sample()

	newLeader := c.waitLeader(electionBudget)
	if newLeader.id == oldID {
		t.Fatalf("旧 Leader %d 已停止，却又被选为 leader", oldID)
	}
	if got := newLeader.status(t).Term; got <= oldTerm {
		t.Fatalf("新 Leader %d term=%d 不高于旧 term=%d", newLeader.id, got, oldTerm)
	}
	t.Logf("Leader 切换: old=%d(term=%d) new=%d(term=%d)",
		oldID, oldTerm, newLeader.id, newLeader.status(t).Term)

	afterTarget := s.put(newLeader, "s2-after-kill", "after")
	survivors := c.activeIDs()
	c.waitApplied(survivors, afterTarget, applyBudget)
	s.assertWriteReadable(survivors, "s2-after-kill", "after")
	// L-03 跨 Leader 切换：旧 Leader 写成功的数据，新 Leader 也必须能读到。
	s.assertWriteReadable(survivors, "s2-before-kill", "before")
	s.sample()

	// 同目录重启旧 Leader。它必须先从 WAL/快照恢复，再通过 Raft 追平。
	restarted := c.restart(oldID)
	c.waitApplied(c.ids, afterTarget, applyBudget)
	c.waitValue(restarted, "s2-before-kill", "before", applyBudget)
	c.waitValue(restarted, "s2-after-kill", "after", applyBudget)
	s.assertWriteReadable([]uint64{oldID}, "s2-before-kill", "before")
	s.assertWriteReadable([]uint64{oldID}, "s2-after-kill", "after")
	s.assertConverged(c.ids)

	s.report()
}

// TestScenarioIsolateLeaderMinority 覆盖“隔离 Leader / 少数派”：
// 旧 Leader 仍可能自称 Leader，但既不能提交写，也不能完成线性读；
// 多数派选出新 Leader 继续服务，恢复后旧 Leader 追平。
func TestScenarioIsolateLeaderMinority(t *testing.T) {
	c, leader := startReadyCluster(t)
	s := newSafetyChecker(c)

	followers := c.followers(leader.id)
	baseTarget := s.put(leader, "s3-base", "0")
	c.waitApplied(c.ids, baseTarget, applyBudget)
	s.assertConverged(c.ids)

	oldTerm := leader.status(t).Term

	// 只隔离 Leader，两个 Follower 仍是多数派。
	c.isolate(leader.id)
	s.sample()

	newLeader := c.waitLeaderAmong(followers, electionBudget)
	if newLeader.id == leader.id {
		t.Fatalf("被隔离的 Leader %d 不可能是多数派的新 Leader", leader.id)
	}
	if got := newLeader.status(t).Term; got <= oldTerm {
		t.Fatalf("新 Leader %d term=%d 不高于旧 term=%d", newLeader.id, got, oldTerm)
	}
	oldStatus := leader.status(t)
	t.Logf("隔离 Leader: old=%d(state=%s term=%d) new=%d(term=%d)",
		leader.id, oldStatus.State, oldStatus.Term, newLeader.id, newLeader.status(t).Term)

	// L-05：旧 Leader 在少数派上的写和线性读都必须失败。
	s.assertMinorityWriteRejected(leader, "s3-minority-write", "x", minorityBudget)
	s.assertMinorityReadRejected(leader, "s3-base", minorityBudget)

	// 多数派继续服务，并且仍能读到隔离前已提交的数据。
	majorityTarget := s.put(newLeader, "s3-majority", "1")
	c.waitApplied(followers, majorityTarget, applyBudget)
	s.assertWriteReadable(followers, "s3-majority", "1")
	s.assertWriteReadable(followers, "s3-base", "0")
	s.sample()

	// 恢复分区：旧 Leader 下台、追平；三个节点 quiesce 后摘要一致。
	c.healAll()
	c.waitApplied(c.ids, majorityTarget, applyBudget)
	for _, id := range c.ids {
		c.waitValue(c.node(id), "s3-majority", "1", applyBudget)
		c.waitValue(c.node(id), "s3-base", "0", applyBudget)
	}
	s.assertWriteReadable(c.ids, "s3-majority", "1")
	s.assertWriteReadable(c.ids, "s3-base", "0")
	s.assertConverged(c.ids)

	s.report()
}

// TestScenarioPartitionRecoveryConverges 覆盖“对称分区后恢复”：
// 少数派 Follower 既不能读也不能写；多数派继续提交；恢复后少数派追平。
func TestScenarioPartitionRecoveryConverges(t *testing.T) {
	c, leader := startReadyCluster(t)
	s := newSafetyChecker(c)

	followers := c.followers(leader.id)
	minorityID, majorityPeerID := followers[0], followers[1]

	baseTarget := s.put(leader, "s4-base", "0")
	c.waitApplied(c.ids, baseTarget, applyBudget)
	s.assertWriteReadable(c.ids, "s4-base", "0")
	s.assertConverged(c.ids)

	// 把 follower 从集群中隔离出去：它无法联系 Leader 和另一个 Follower。
	c.isolate(minorityID)
	s.sample()

	majorityTarget := s.put(leader, "s4-during", "1")
	majorityIDs := []uint64{leader.id, majorityPeerID}
	c.waitApplied(majorityIDs, majorityTarget, applyBudget)
	s.assertWriteReadable(majorityIDs, "s4-during", "1")
	s.assertWriteReadable(majorityIDs, "s4-base", "0")

	// L-05：少数派 Follower 的线性读和写都不能成功。
	minority := c.node(minorityID)
	s.assertMinorityReadRejected(minority, "s4-base", minorityBudget)
	s.assertMinorityWriteRejected(minority, "s4-minority-write", "x", minorityBudget)

	// 隔离侧在故障期间确实看不到多数派的新写入。
	c.assertKeyAbsentFor(minority, "s4-during", 200*time.Millisecond)
	s.sample()

	// 恢复链路，少数派追平，三个节点摘要一致。
	c.healAll()
	c.waitApplied(c.ids, majorityTarget, applyBudget)
	for _, id := range c.ids {
		c.waitValue(c.node(id), "s4-during", "1", applyBudget)
		c.waitValue(c.node(id), "s4-base", "0", applyBudget)
	}
	s.assertWriteReadable(c.ids, "s4-during", "1")
	s.assertWriteReadable(c.ids, "s4-base", "0")
	s.assertConverged(c.ids)

	s.report()
}
