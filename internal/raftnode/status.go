package raftnode

import (
	"fmt"
	"mini-etcd/internal/config"

	"go.etcd.io/etcd/raft/v3"
)

// NodeStatus 是 Raft 节点运行状态的一份只读快照，供故障注入测试与本地诊断使用。
//
// 它解决的是 Prometheus 指标的一个结构性限制：指标是进程级全局变量，
// 同一个测试进程里启动 3 个节点时，后启动的节点会覆盖先启动节点的
// minietcd_raft_state / minietcd_raft_commit_index。要按节点做 quiesce
// （等 appliedIndex 追平并稳定）只能直接读节点对象。
//
// 该类型不参与 Raft 决策，也不通过 gRPC 暴露；生产环境的对外观测仍以
// internal/metrics 为准。
//
// 字段语义：
//   - AppliedIndex 是状态机（MVCC/Applier）已应用的最高日志索引，
//     不是 raft.Status().Applied（后者在 Ready 被消费后就推进，可能领先于
//     真正写入 bbolt 的位置）；
//   - ConsistentIndex 是 bbolt 里持久化的已应用索引，重启后从它恢复；
//   - SnapshotIndex 是最近一次生成或安装的快照索引。
type NodeStatus struct {
	ID              uint64
	State           string // Follower / PreCandidate / Candidate / Leader
	Term            uint64
	LeaderID        uint64
	CommitIndex     uint64
	AppliedIndex    uint64
	ConsistentIndex uint64
	LastLogIndex    uint64
	SnapshotIndex   uint64
	Members         map[uint64]config.Member
}

// Status 返回当前节点的运行状态快照。
//
// 方法名覆盖了内嵌 raft.Node 的 Status()；包内需要 raft 原始状态的地方
// 必须显式写 rn.Node.Status()。这是有意的：RaftNode 的使用者通常想要的是
// 这里带状态机索引的视图，而不是 raft 库的 BasicStatus。
//
// 并发安全：raft.Node.Status() 自带锁；appliedIndex / lastSnapshotIndex 是
// atomic；成员表走 membersMu；LastIndex 读的是带锁的 MemoryStorage。
// 返回值里的 Members 是副本，调用方可以自由修改。
func (rn *RaftNode) Status() (NodeStatus, error) {
	status := rn.Node.Status()

	lastLogIndex, err := rn.storage.LastIndex()
	if err != nil {
		return NodeStatus{}, fmt.Errorf("raftnode: 读取最后日志索引失败: %w", err)
	}
	consistentIndex, err := rn.applier.GetConsistentIndex()
	if err != nil {
		return NodeStatus{}, fmt.Errorf("raftnode: 读取 consistentIndex 失败: %w", err)
	}

	return NodeStatus{
		ID:              rn.nodeID,
		State:           raftStateString(status.RaftState),
		Term:            status.Term,
		LeaderID:        status.Lead,
		CommitIndex:     status.Commit,
		AppliedIndex:    rn.appliedIndex.Load(),
		ConsistentIndex: consistentIndex,
		LastLogIndex:    lastLogIndex,
		SnapshotIndex:   rn.lastSnapshotIndex.Load(),
		Members:         rn.Membership(),
	}, nil
}

// raftStateString 把 raft.StateType 转成便于测试断言和日志阅读的短名称。
func raftStateString(state raft.StateType) string {
	switch state {
	case raft.StateFollower:
		return "Follower"
	case raft.StatePreCandidate:
		return "PreCandidate"
	case raft.StateCandidate:
		return "Candidate"
	case raft.StateLeader:
		return "Leader"
	default:
		return state.String()
	}
}
