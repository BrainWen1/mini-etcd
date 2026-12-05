package integration

// 快照追赶测试（T2）。
//
// 覆盖的场景（docs/fault-injection.md §8.4）：
//  1. 停掉一个 follower；
//  2. leader 继续写入，触发本地快照与日志压缩；
//  3. 重启 follower，它的 nextIndex 落在 leader 已压缩的范围之前；
//  4. leader 只能发送快照，follower 安装快照后继续追平日志；
//  5. 三节点状态摘要一致，且 follower 确实安装过 leader 的快照。
//
// 为什么需要可配置的快照阈值：
//   - 默认阈值是 10000，真实写入要超过一万条才会生成快照；
//   - 日志压缩还会保留最近 1000 条（raftnode.CompactRetainCount），
//     所以 follower 至少要落后 1000 条以上，leader 才会真正发快照；
//   - 测试把阈值调到几百条，写 ~1300 条就能同时满足“生成快照”和
//     “压缩掉 follower 需要的日志”，无需写一万条。
//
// 断言的关键不是“follower 最终能读到数据”（普通日志复制也能做到），
// 而是 follower 的 SnapshotIndex 跳到了 leader 的快照索引：
// 只有安装快照才会让这个字段前进。

import (
	"fmt"
	"testing"

	"mini-etcd/internal/raftnode"
)

const (
	// 测试用快照阈值：几百条写入就会触发多次快照。
	catchUpSnapshotThreshold uint64 = 200
	// 写入量必须大于 CompactRetainCount(1000)，否则 leader 仍保留着
	// follower 需要的日志，走的是普通日志复制而不是快照。
	catchUpWrites = 1300
)

func TestSnapshotCatchUpAfterLogCompaction(t *testing.T) {
	c := newTestClusterWithOptions(t, testClusterOptions{
		snapshotThreshold: catchUpSnapshotThreshold,
	}, 1, 2, 3)

	leader := c.waitLeader(electionBudget)
	c.waitMembers(3, applyBudget)

	// 选一个 follower 作为落后者。ID 顺序稳定，失败时容易复现。
	var victimID uint64
	for _, id := range c.ids {
		if id != leader.id {
			victimID = id
			break
		}
	}
	victim := c.node(victimID)

	// 先写一条并确认 follower 已经应用，再把它的日志末尾固定下来。
	c.put(leader, "catchup/before-stop", "v")
	stoppedStatus := victim.status(t)
	stoppedAt := stoppedStatus.LastLogIndex
	stoppedSnapshot := stoppedStatus.SnapshotIndex
	c.stop(victimID)

	// 在 leader 上继续写。多数派仍然在线（leader + 另一个 follower），
	// 写入不会因为 victim 停止而失败。
	var lastKey, lastValue string
	for i := 0; i < catchUpWrites; i++ {
		lastKey = fmt.Sprintf("catchup/%05d", i)
		lastValue = fmt.Sprintf("v-%05d", i)
		c.put(leader, lastKey, lastValue)
	}

	leaderStatus := leader.status(t)
	if leaderStatus.SnapshotIndex == 0 {
		t.Fatalf("leader 没有生成快照: %+v", leaderStatus)
	}
	// 前置条件必须成立，否则测试会退化成“普通日志追赶”而失去意义：
	// leader 压缩到 SnapshotIndex-CompactRetainCount，这个边界已经越过
	// victim 的日志末尾，follower 只能通过快照追上。
	compactBoundary := uint64(0)
	if leaderStatus.SnapshotIndex > raftnode.CompactRetainCount {
		compactBoundary = leaderStatus.SnapshotIndex - raftnode.CompactRetainCount
	}
	if compactBoundary <= stoppedAt {
		t.Fatalf("前置条件不成立: leader 快照索引=%d, 压缩边界=%d, victim 日志末尾=%d；"+
			"需要 snapshotIndex > stoppedAt + CompactRetainCount(%d)",
			leaderStatus.SnapshotIndex, compactBoundary, stoppedAt, raftnode.CompactRetainCount)
	}

	// 重启 victim：它从本地 WAL 恢复旧日志前缀，再向 leader 请求追赶。
	// 此时 leader 的 firstIndex 已经大于它的 nextIndex，只能发快照。
	restarted := c.restart(victimID)

	// 等它追上 leader 当前已应用的位置，并能读到最后一次写入。
	c.waitApplied([]uint64{victimID}, leaderStatus.AppliedIndex, applyBudget)
	c.waitValue(restarted, lastKey, lastValue, applyBudget)
	// 摘要包含 MVCC 与幂等表顺序，三节点必须完全一致。
	digest := c.waitDigestEqual(c.ids, applyBudget)

	after := restarted.status(t)
	// 核心断言：只有安装快照才会把 SnapshotIndex 推进到 leader 的快照索引。
	if after.SnapshotIndex < leaderStatus.SnapshotIndex {
		t.Fatalf("victim 没有安装 leader 的快照: victim SnapshotIndex=%d, leader SnapshotIndex=%d；"+
			"停止时 snapshot=%d, lastLog=%d, 当前状态:\n%s",
			after.SnapshotIndex, leaderStatus.SnapshotIndex, stoppedSnapshot, stoppedAt, c.dumpStatuses())
	}
	if after.SnapshotIndex <= stoppedSnapshot {
		t.Fatalf("victim SnapshotIndex 没有前进: before=%d after=%d（快照追赶路径未触发）",
			stoppedSnapshot, after.SnapshotIndex)
	}

	t.Logf("快照追赶通过: follower=%d stoppedAt=%d stoppedSnapshot=%d leaderSnapshot=%d "+
		"restartedSnapshot=%d applied=%d digest=%s",
		victimID, stoppedAt, stoppedSnapshot, leaderStatus.SnapshotIndex,
		after.SnapshotIndex, after.AppliedIndex, digest.Hash)
}
