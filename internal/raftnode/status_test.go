package raftnode

import (
	"context"
	"testing"
	"time"

	"mini-etcd/internal/apply"
	"mini-etcd/internal/backend"
	"mini-etcd/internal/config"
	"mini-etcd/internal/mvcc"
	"mini-etcd/internal/storage"
	"mini-etcd/internal/types"
)

// TestStatusReportsLeaderAndAppliedIndex 在真实的单节点集群上验证 Status()
// 暴露的字段与状态机推进一致。
//
// 这条测试同时是并发安全性的回归：Status() 在 Run 循环运行期间由测试协程
// 反复调用，CI 的 -race 会检查 appliedIndex / lastSnapshotIndex / 成员表的读写。
func TestStatusReportsLeaderAndAppliedIndex(t *testing.T) {
	walDir, snapDir := t.TempDir(), t.TempDir()
	w, err := storage.OpenWAL(walDir, snapDir)
	if err != nil {
		t.Fatalf("OpenWAL: %v", err)
	}
	defer w.Close()

	be, err := backend.NewBackend(t.TempDir())
	if err != nil {
		t.Fatalf("NewBackend: %v", err)
	}
	defer be.Close()
	m := mvcc.NewMVCC(be)
	defer m.Close()
	applier := apply.NewApplier(m)

	cfg := config.Default(1,
		map[uint64]string{1: "127.0.0.1:8001"},
		map[uint64]string{1: "127.0.0.1:10001"})
	rn := NewRaftNode(cfg, w, nopTransport{}, applier)

	stop := make(chan struct{})
	done := make(chan struct{})
	go func() {
		rn.Run(stop, 10*time.Millisecond)
		close(done)
	}()
	defer func() {
		close(stop)
		<-done
	}()

	waitForLeader(t, rn, 1)

	// 选主之后的基本字段。
	leaderStatus, err := rn.Status()
	if err != nil {
		t.Fatalf("Status after election: %v", err)
	}
	if leaderStatus.ID != 1 {
		t.Fatalf("ID = %d, want 1", leaderStatus.ID)
	}
	if leaderStatus.State != "Leader" {
		t.Fatalf("State = %q, want Leader", leaderStatus.State)
	}
	if leaderStatus.LeaderID != 1 {
		t.Fatalf("LeaderID = %d, want 1", leaderStatus.LeaderID)
	}
	if leaderStatus.Term == 0 {
		t.Fatal("Term = 0, want > 0")
	}
	member, ok := leaderStatus.Members[1]
	if !ok || member.RaftAddr != "127.0.0.1:8001" || member.GRPCAddr != "127.0.0.1:10001" {
		t.Fatalf("Members = %+v, want node 1 with both addresses", leaderStatus.Members)
	}

	// 提交一条真实 PUT，等状态机追平。
	data, err := types.EncodePutCommand("req-status", "status-key", "status-value", 0)
	if err != nil {
		t.Fatalf("EncodePutCommand: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := rn.Node.Propose(ctx, data); err != nil {
		t.Fatalf("Propose: %v", err)
	}

	deadline := time.Now().Add(3 * time.Second)
	var applied NodeStatus
	for {
		// 反复调用 Status()，直到 appliedIndex 追平 commitIndex。
		applied, err = rn.Status()
		if err != nil {
			t.Fatalf("Status while applying: %v", err)
		}
		// 单节点上 commit 会很快追平；等 applied 与 consistent 都到达 commit。
		if applied.AppliedIndex > 0 &&
			applied.AppliedIndex == applied.CommitIndex &&
			applied.ConsistentIndex == applied.CommitIndex {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("状态机未在 3s 内追平: %+v", applied)
		}
		time.Sleep(10 * time.Millisecond)
	}

	if got, ok := applier.Get("status-key"); !ok || got != "status-value" {
		t.Fatalf("Get(status-key) = %q, %v; want status-value, true", got, ok)
	}
	t.Logf("node status after write: %+v", applied)

	// 索引之间的基本关系：applied <= commit <= last log。
	if applied.AppliedIndex > applied.CommitIndex {
		t.Fatalf("AppliedIndex %d > CommitIndex %d", applied.AppliedIndex, applied.CommitIndex)
	}
	if applied.CommitIndex > applied.LastLogIndex {
		t.Fatalf("CommitIndex %d > LastLogIndex %d", applied.CommitIndex, applied.LastLogIndex)
	}
	if applied.SnapshotIndex > applied.LastLogIndex {
		t.Fatalf("SnapshotIndex %d > LastLogIndex %d", applied.SnapshotIndex, applied.LastLogIndex)
	}
}
