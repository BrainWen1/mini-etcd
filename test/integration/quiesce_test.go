package integration

// Quiesce（静默）是状态比较前的屏障。
//
// 为什么不能直接比较两个节点的数据：
//   - Follower 天然可能落后几条日志，短暂不一致是正确行为；
//   - 刚恢复链路的节点可能还在追日志，此时比较摘要会产生假阳性；
//   - 固定 sleep 在慢机器/CI 上并不可靠。
//
// 因此流程严格按 docs/consistency-invariants.md §11.4：
//  1. 测试本身是同步写入，调用 quiesce 时已经停写；
//  2. 在多数派 leader 上写一条唯一探针 key，并等待它应用成功；
//  3. 轮询所有参与比较的节点，直到 appliedIndex ≥ 探针目标、
//     commit == applied、consistentIndex ≤ applied；
//  4. 所有节点摘要相同，并且 applied/commit/consistent/digest 在
//     digestStableWindow 内连续保持不变；
//  5. 才返回摘要，交给 S-03/C-05 断言使用。
//
// 探针本身会推进 revision，这是有意的：它证明“停写后还有一条写被所有节点
// 应用”，从而把 quiesce 点固定在一个明确的日志索引上。

import (
	"fmt"
	"strings"
	"time"

	"mini-etcd/internal/apply"
)

// quiesceNode 是一次稳态采样中单个节点的关键字段。
type quiesceNode struct {
	id         uint64
	applied    uint64
	commit     uint64
	consistent uint64
	digest     apply.StateDigest
}

// quiesce 写入探针并等待集群进入可比较的稳态，返回所有节点一致的摘要。
//
// ids 必须是当前可达、应当参与比较的节点。被隔离/已停止的节点不要传进来：
// 它们本来就不应该追平，要求它们达到 target 会让正确行为超时。
func (c *testCluster) quiesce(ids []uint64, timeout time.Duration) apply.StateDigest {
	c.t.Helper()
	if len(ids) == 0 {
		c.t.Fatal("quiesce: 没有可比较的节点")
	}

	// 探针是一次真实写：必须找到该子集内的稳定 leader。
	// 如果这里失败，说明多数派没有恢复，属于活性问题，不应继续做状态比较。
	leader := c.waitLeaderAmong(ids, timeout)
	probeKey := fmt.Sprintf("__quiesce__/%d/%d", c.seed, c.seq.Add(1))
	probeValue := fmt.Sprintf("seed=%d", c.seed)
	target, err := c.tryPut(leader, probeKey, probeValue, timeout)
	if err != nil {
		c.t.Fatalf("quiesce 探针写入失败: leader=%d key=%q target=%d: %v；状态:\n%s",
			leader.id, probeKey, target, err, c.dumpStatuses())
	}

	// 先等到所有节点都应用了探针，再开始判断“连续两次不变化”。
	// 否则可能刚好在节点追日志的中途采样到两次相同（但还没追上）。
	c.waitApplied(ids, target, timeout)

	deadline := time.Now().Add(timeout)
	var (
		lastKey     string
		stableSince time.Time
	)
	for {
		now := time.Now()
		nodes, stable, err := c.sampleQuiesce(ids, target)
		if err == nil && stable {
			key := quiesceKey(nodes)
			if key != lastKey {
				lastKey = key
				stableSince = now
			} else if now.Sub(stableSince) >= digestStableWindow {
				d := nodes[0].digest
				c.t.Logf("quiesce 完成: nodes=%v probe=%q target=%d stable=%s digest=%s",
					ids, probeKey, target, digestStableWindow.Round(time.Millisecond), d.Hash)
				return d
			}
		} else {
			lastKey = ""
			stableSince = time.Time{}
		}

		if now.After(deadline) {
			c.t.Fatalf("quiesce 未在 %s 内稳定: target=%d err=%v；摘要:\n%s\n状态:\n%s",
				timeout, target, err, c.dumpDigests(ids), c.dumpStatuses())
		}
		time.Sleep(pollInterval)
	}
}

// sampleQuiesce 读取一轮稳态条件。stable 为 true 要求：
//   - 每个节点 applied ≥ target，且 commit == applied、consistent ≤ applied；
//   - 所有节点摘要完全相同。
//
// 返回 error 只表示读取状态/摘要失败，调用方会按活性超时处理。
func (c *testCluster) sampleQuiesce(ids []uint64, target uint64) ([]quiesceNode, bool, error) {
	nodes := make([]quiesceNode, 0, len(ids))
	var first apply.StateDigest
	stable := true

	for i, id := range ids {
		n := c.nodes[id]
		if n == nil {
			return nil, false, fmt.Errorf("node %d 未运行", id)
		}
		st, err := n.rn.Status()
		if err != nil {
			return nil, false, fmt.Errorf("node %d Status: %w", id, err)
		}
		if st.AppliedIndex < target {
			stable = false
		}
		// quiesce 的稳态定义：没有已提交但未应用的日志。
		if st.CommitIndex != st.AppliedIndex {
			stable = false
		}
		// 重启重放窗口里 consistentIndex 可能短暂领先 appliedIndex；
		// 真正稳态时状态机持久化位置不应超过 Raft 已应用位置。
		if st.ConsistentIndex > st.AppliedIndex {
			stable = false
		}

		d, err := n.ap.StateDigest()
		if err != nil {
			return nil, false, fmt.Errorf("node %d StateDigest: %w", id, err)
		}
		if i == 0 {
			first = d
		} else if d != first {
			stable = false
		}

		nodes = append(nodes, quiesceNode{
			id:         id,
			applied:    st.AppliedIndex,
			commit:     st.CommitIndex,
			consistent: st.ConsistentIndex,
			digest:     d,
		})
	}
	return nodes, stable, nil
}

// quiesceKey 把一轮采样编码成可比较字符串。
// 摘要 Hash 已经覆盖 revision/consistentIndex/数据/租约/成员；这里再带上
// 各节点的 applied/commit/consistent，确保“状态没变但还有日志在追”的情况
// 不会被误判成稳定。
func quiesceKey(nodes []quiesceNode) string {
	var b strings.Builder
	for _, n := range nodes {
		fmt.Fprintf(&b, "%d:%d:%d:%d:%s;", n.id, n.applied, n.commit, n.consistent, n.digest.Hash)
	}
	return b.String()
}
