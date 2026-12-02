package apply

import (
	"mini-etcd/internal/backend"
	"mini-etcd/internal/mvcc"
	"mini-etcd/internal/types"
	"testing"
	"time"

	"go.etcd.io/etcd/raft/v3/raftpb"
)

func newTestApplier(t *testing.T) *Applier {
	t.Helper()

	be, err := backend.NewBackend(t.TempDir())
	if err != nil {
		t.Fatalf("failed to open backend: %v", err)
	}
	t.Cleanup(func() {
		if err := be.Close(); err != nil {
			t.Errorf("failed to close backend: %v", err)
		}
	})
	return NewApplier(mvcc.NewMVCC(be))
}

// TestCommandRoundTripWithSpaces 验证 key/value 中包含空格、换行时仍能正确编解码。
//
// 旧实现使用空格分隔命令（"reqID PUT key value"），内含空格的 value 会让
// strings.Split 得到超过 4 段，整条命令被静默丢弃，客户端只能等到超时。
func TestCommandRoundTripWithSpaces(t *testing.T) {
	cases := []struct {
		key   string
		value string
	}{
		{key: "hello world", value: "mini etcd"},
		{key: "k", value: "line1\nline2"},
		{key: " json ", value: `{"a":"b c"}`},
	}

	for _, tc := range cases {
		data, err := types.EncodePutCommand("1-1", tc.key, tc.value, 0)
		if err != nil {
			t.Fatalf("EncodePutCommand(%q, %q): %v", tc.key, tc.value, err)
		}
		cmd, ok := types.DecodeCommand(data)
		if !ok {
			t.Fatalf("decodeCommand(%q) failed", string(data))
		}
		if cmd.RequestID != "1-1" || cmd.Op != "PUT" || cmd.Key != tc.key || cmd.Value != tc.value {
			t.Fatalf("decodeCommand round trip = %+v, want key=%q value=%q", cmd, tc.key, tc.value)
		}
	}
}

// TestApplyTxn 验证 TXN 日志会被状态机执行，并唤醒等待的客户端。
func TestApplyTxn(t *testing.T) {
	a := newTestApplier(t)

	seed, err := types.EncodePutCommand("seed", "balance", "100", 0)
	if err != nil {
		t.Fatalf("EncodePutCommand: %v", err)
	}
	if err := a.Apply([]raftpb.Entry{{Index: 1, Type: raftpb.EntryNormal, Data: seed}}); err != nil {
		t.Fatalf("Apply(seed): %v", err)
	}

	txnData, err := types.EncodeTxnCommand(types.TxnCommand{
		RequestID: "txn-1",
		Compares:  []types.Compare{{Key: "balance", Op: "==", Value: "100"}},
		Success:   []types.Operation{{Op: "PUT", Key: "balance", Value: "90"}},
		Failure:   []types.Operation{{Op: "PUT", Key: "balance", Value: "0"}},
	})
	if err != nil {
		t.Fatalf("EncodeTxnCommand: %v", err)
	}

	waitCh := a.RegisterWaiter("txn-1")
	if err := a.Apply([]raftpb.Entry{{Index: 2, Type: raftpb.EntryNormal, Data: txnData}}); err != nil {
		t.Fatalf("Apply(txn): %v", err)
	}
	select {
	case res := <-waitCh:
		if res.Err != nil {
			t.Fatalf("Txn apply error = %v, want nil", res.Err)
		}
		if !res.Succeeded {
			t.Fatal("compares 全部命中，Result.Succeeded 应为 true")
		}
	default:
		t.Fatal("TXN 应用后没有通知等待者")
	}

	if got, _ := a.Get("balance"); got != "90" {
		t.Fatalf("balance = %q, want 90", got)
	}
}

// TestApplyTxnReportsBranch 验证 TXN 是否走 success 分支会通过 Result.Succeeded
// 返回给客户端：分布式锁靠它判断抢锁是否成功。
//
// 两个客户端用同一个 compare（lock == ""）先后抢锁：第一个成功写入，
// 第二个的 compare 不再成立、应走 failure 分支并拿到 Succeeded=false，
// 但两者都不能返回错误——"没抢到锁"是正常结果，不是状态机故障。
func TestApplyTxnReportsBranch(t *testing.T) {
	a := newTestApplier(t)

	acquire := func(reqID string, index uint64) types.Result {
		t.Helper()
		data, err := types.EncodeTxnCommand(types.TxnCommand{
			RequestID: reqID,
			Compares:  []types.Compare{{Key: "lock", Op: "==", Value: ""}},
			Success:   []types.Operation{{Op: "PUT", Key: "lock", Value: reqID}},
		})
		if err != nil {
			t.Fatalf("EncodeTxnCommand(%s): %v", reqID, err)
		}
		waitCh := a.RegisterWaiter(reqID)
		if err := a.Apply([]raftpb.Entry{{Index: index, Type: raftpb.EntryNormal, Data: data}}); err != nil {
			t.Fatalf("Apply(%s): %v", reqID, err)
		}
		select {
		case res := <-waitCh:
			if res.Err != nil {
				t.Fatalf("waiter %s got error %v, want nil", reqID, res.Err)
			}
			return res
		default:
			t.Fatalf("waiter %s 没有被通知", reqID)
			return types.Result{}
		}
	}

	if res := acquire("client-1", 1); !res.Succeeded {
		t.Fatal("第一个事务的 compare 成立，Succeeded 应为 true")
	}
	if got, _ := a.Get("lock"); got != "client-1" {
		t.Fatalf("lock = %q, want client-1", got)
	}

	if res := acquire("client-2", 2); res.Succeeded {
		t.Fatal("锁已被占用，第二个事务应走 failure 分支并返回 Succeeded=false")
	}
	if got, _ := a.Get("lock"); got != "client-1" {
		t.Fatalf("lock = %q, want client-1（失败分支不应改写锁）", got)
	}
}

// TestApplyUnparseableTxnNotifiesWaiter 验证无法解析为 TxnCommand 的 TXN 日志
// 会被跳过（不阻断后续日志），同时唤醒等待者，避免客户端一直等到超时。
func TestApplyUnparseableTxnNotifiesWaiter(t *testing.T) {
	a := newTestApplier(t)

	// 信封能解析出 request_id 和 op=TXN，但事务体本身不是合法结构。
	data := []byte(`{"request_id":"bad-1","op":"TXN","compares":"not-an-array"}`)
	waitCh := a.RegisterWaiter("bad-1")

	if err := a.Apply([]raftpb.Entry{{Index: 1, Type: raftpb.EntryNormal, Data: data}}); err != nil {
		t.Fatalf("Apply(unparseable txn) = %v, want nil（跳过该日志）", err)
	}
	select {
	case res := <-waitCh:
		if res.Err == nil {
			t.Fatal("无法解析的事务应通知等待者错误")
		}
	default:
		t.Fatal("无法解析的事务没有通知等待者")
	}
}

// TestApplyInvalidTxnSkipped 验证非法事务只被跳过并唤醒等待者，
// 不会写入数据，也不会阻断同一批次里的其它正常日志。
//
// 一批日志现在共用一个 bbolt 事务（见 MVCC.ApplyBatch）。如果把非法事务交给
// 存储层执行，失败会让整批回滚，连带丢掉同一批里已经成功的写；所以在进入批次
// 之前先校验，非法事务只跳过自己。
func TestApplyInvalidTxnSkipped(t *testing.T) {
	a := newTestApplier(t)

	// DecodeTxnCommand 能解析，但比较运算符不受支持。
	data := []byte(`{"request_id":"bad-2","op":"TXN","compares":[{"key":"k","op":"~=","value":"v"}],"success":[{"op":"PUT","key":"a","value":"1"}]}`)
	put, err := types.EncodePutCommand("next", "b", "2", 0)
	if err != nil {
		t.Fatalf("EncodePutCommand: %v", err)
	}
	waitCh := a.RegisterWaiter("bad-2")

	// 非法事务和一条正常 PUT 在同一个 Ready 里
	entries := []raftpb.Entry{
		{Index: 1, Type: raftpb.EntryNormal, Data: data},
		{Index: 2, Type: raftpb.EntryNormal, Data: put},
	}
	if err := a.Apply(entries); err != nil {
		t.Fatalf("Apply(batch with invalid txn) = %v, want nil（跳过该条日志）", err)
	}
	select {
	case res := <-waitCh:
		if res.Err == nil {
			t.Fatal("非法事务应通知等待者错误")
		}
	default:
		t.Fatal("非法事务没有通知等待者")
	}
	if _, ok := a.Get("a"); ok {
		t.Fatal("非法事务不应写入数据")
	}

	// 同一批次里的正常日志不受影响
	if got, _ := a.Get("b"); got != "2" {
		t.Fatalf("b = %q, want 2", got)
	}
	idx, err := a.GetConsistentIndex()
	if err != nil {
		t.Fatalf("GetConsistentIndex: %v", err)
	}
	if idx != 2 {
		t.Fatalf("GetConsistentIndex() = %d, want 2", idx)
	}
}

// TestApplyBatchNotifiesOnlyAfterCommit 验证一批日志里的等待者都会在整批提交后
// 收到通知，并且 PUT / DELETE / TXN 混合的一批日志按顺序全部生效。
func TestApplyBatchNotifiesOnlyAfterCommit(t *testing.T) {
	a := newTestApplier(t)

	put1, _ := types.EncodePutCommand("put-1", "a", "1", 0)
	put2, _ := types.EncodePutCommand("put-2", "b", "2", 0)
	del, _ := types.EncodeDeleteCommand("del-1", "a")
	txnData, err := types.EncodeTxnCommand(types.TxnCommand{
		RequestID: "txn-1",
		Compares:  []types.Compare{{Key: "b", Op: "==", Value: "2"}},
		Success:   []types.Operation{{Op: "PUT", Key: "c", Value: "3"}},
	})
	if err != nil {
		t.Fatalf("EncodeTxnCommand: %v", err)
	}

	waiters := map[string]chan types.Result{
		"put-1": a.RegisterWaiter("put-1"),
		"put-2": a.RegisterWaiter("put-2"),
		"del-1": a.RegisterWaiter("del-1"),
		"txn-1": a.RegisterWaiter("txn-1"),
	}
	entries := []raftpb.Entry{
		{Index: 1, Type: raftpb.EntryNormal, Data: put1},
		{Index: 2, Type: raftpb.EntryNormal, Data: put2},
		{Index: 3, Type: raftpb.EntryNormal, Data: del},
		{Index: 4, Type: raftpb.EntryNormal, Data: txnData},
	}
	if err := a.Apply(entries); err != nil {
		t.Fatalf("Apply(batch): %v", err)
	}

	for id, ch := range waiters {
		select {
		case res := <-ch:
			if res.Err != nil {
				t.Fatalf("waiter %s got error %v, want nil", id, res.Err)
			}
		default:
			t.Fatalf("waiter %s 没有被通知", id)
		}
	}

	if _, ok := a.Get("a"); ok {
		t.Fatal("a 应已被删除")
	}
	if got, _ := a.Get("b"); got != "2" {
		t.Fatalf("b = %q, want 2", got)
	}
	if got, _ := a.Get("c"); got != "3" {
		t.Fatalf("c = %q, want 3", got)
	}
	idx, err := a.GetConsistentIndex()
	if err != nil {
		t.Fatalf("GetConsistentIndex: %v", err)
	}
	if idx != 4 {
		t.Fatalf("GetConsistentIndex() = %d, want 4", idx)
	}
}

// TestApplyLeaseRevokeOrderedAfterPut 验证同一批 Ready 里
// [LEASE_GRANT, PUT lease, LEASE_REVOKE] 按日志顺序生效。
//
// 租约命令是立即应用的，而 PUT 会先攒进批次。如果不先 flush 批次，
// Revoke 会在 Put 之前执行：key 写进去时租约已经不存在，绑定落空，
// key 永远不会被回收。
func TestApplyLeaseRevokeOrderedAfterPut(t *testing.T) {
	a := newTestApplier(t)

	grant, err := types.EncodeLeaseCommand(types.LeaseCommand{
		RequestID: "grant-1", Op: types.OpLeaseGrant, LeaseID: 100, TTL: 60,
		LeaseStart: time.Now().Unix(),
	})
	if err != nil {
		t.Fatalf("EncodeLeaseCommand(grant): %v", err)
	}
	put, err := types.EncodePutCommand("put-1", "k", "v", 100)
	if err != nil {
		t.Fatalf("EncodePutCommand: %v", err)
	}
	revoke, err := types.EncodeLeaseCommand(types.LeaseCommand{
		RequestID: "revoke-1", Op: types.OpLeaseRevoke, LeaseID: 100,
	})
	if err != nil {
		t.Fatalf("EncodeLeaseCommand(revoke): %v", err)
	}

	waiters := map[string]chan types.Result{
		"grant-1":  a.RegisterWaiter("grant-1"),
		"put-1":    a.RegisterWaiter("put-1"),
		"revoke-1": a.RegisterWaiter("revoke-1"),
	}
	entries := []raftpb.Entry{
		{Index: 1, Type: raftpb.EntryNormal, Data: grant},
		{Index: 2, Type: raftpb.EntryNormal, Data: put},
		{Index: 3, Type: raftpb.EntryNormal, Data: revoke},
	}
	if err := a.Apply(entries); err != nil {
		t.Fatalf("Apply: %v", err)
	}
	for id, ch := range waiters {
		select {
		case res := <-ch:
			if res.Err != nil {
				t.Fatalf("waiter %s got error %v, want nil", id, res.Err)
			}
		default:
			t.Fatalf("waiter %s 没有被通知", id)
		}
	}

	// 租约在 PUT 之后才被撤销，所以 key 必须已被删除
	if _, ok := a.Get("k"); ok {
		t.Fatal("租约撤销后 k 应已被删除（Revoke 被提前执行会导致 key 泄漏）")
	}
	idx, err := a.GetConsistentIndex()
	if err != nil {
		t.Fatalf("GetConsistentIndex: %v", err)
	}
	if idx != 3 {
		t.Fatalf("GetConsistentIndex() = %d, want 3", idx)
	}
}

// TestApplyKeepAliveUnknownLeaseDoesNotFail 验证对不存在的租约续租只会把错误
// 返回给客户端，不会让 Apply 失败——Apply 返回错误会让 Raft 循环 log.Fatalf
// 退出整个节点，任何客户端都能用一次过期的 keepalive 打挂集群。
func TestApplyKeepAliveUnknownLeaseDoesNotFail(t *testing.T) {
	a := newTestApplier(t)

	keepAlive, err := types.EncodeLeaseCommand(types.LeaseCommand{
		RequestID: "ka-1", Op: types.OpLeaseKeepAlive, LeaseID: 999,
		LeaseStart: time.Now().Unix(),
	})
	if err != nil {
		t.Fatalf("EncodeLeaseCommand(keepalive): %v", err)
	}
	put, err := types.EncodePutCommand("put-1", "k", "v", 0)
	if err != nil {
		t.Fatalf("EncodePutCommand: %v", err)
	}

	kaCh := a.RegisterWaiter("ka-1")
	entries := []raftpb.Entry{
		{Index: 1, Type: raftpb.EntryNormal, Data: keepAlive},
		{Index: 2, Type: raftpb.EntryNormal, Data: put},
	}
	if err := a.Apply(entries); err != nil {
		t.Fatalf("Apply = %v, want nil（租约不存在是客户端错误，不是状态机故障）", err)
	}
	select {
	case res := <-kaCh:
		if res.Err == nil {
			t.Fatal("对不存在的租约续租应返回错误")
		}
	default:
		t.Fatal("keepalive 没有通知等待者")
	}
	if got, _ := a.Get("k"); got != "v" {
		t.Fatalf("Get(k) = %q, want v（keepalive 失败不应阻断后续日志）", got)
	}
}

// TestApplierForceSyncAlwaysFlushes 验证 Applier.ForceSync 透传到无条件刷盘。
//
// Raft 循环在快照落盘后、截断 WAL 前调用它；只要它被跳过，掉电就可能同时
// 丢掉状态机和 WAL 两份数据，所以这里断言空刷也会真正执行。
func TestApplierForceSyncAlwaysFlushes(t *testing.T) {
	be, err := backend.NewBackend(t.TempDir())
	if err != nil {
		t.Fatalf("failed to open backend: %v", err)
	}
	m := mvcc.NewMVCC(be)
	t.Cleanup(func() {
		_ = m.Close()
		_ = be.Close()
	})
	a := NewApplier(m)

	if err := a.ForceSync(); err != nil {
		t.Fatalf("ForceSync: %v", err)
	}
	if got := be.SyncCount(); got != 1 {
		t.Fatalf("ForceSync 没有真正刷盘，SyncCount = %d，期望 1", got)
	}
	if err := a.ForceSync(); err != nil {
		t.Fatalf("ForceSync: %v", err)
	}
	if got := be.SyncCount(); got != 2 {
		t.Fatalf("空刷时 ForceSync 提前返回，SyncCount = %d，期望 2", got)
	}
}

// TestApplyPutIdempotentAcrossRetries 验证同一个客户端请求 ID 的重试只会执行一次。
//
// 客户端在"请求已提交、响应丢失"时会换节点重试。如果去重只存在于 Leader 进程的
// 内存里，换了 Leader 就会再次执行；这里模拟两条携带同一 ClientRequestID 的日志，
// 第二条即使内容不同也必须被跳过，否则说明去重没有落在状态机里。
func TestApplyPutIdempotentAcrossRetries(t *testing.T) {
	a := newTestApplier(t)

	first, err := types.EncodePutCommandWithClientID("req-1", "client-put-1", "k", "v1", 0)
	if err != nil {
		t.Fatalf("EncodePutCommandWithClientID: %v", err)
	}
	if err := a.Apply([]raftpb.Entry{{Index: 1, Type: raftpb.EntryNormal, Data: first}}); err != nil {
		t.Fatalf("Apply(first): %v", err)
	}

	// 重试：客户端请求 ID 相同，但请求体不同。去重生效时值应保持 v1。
	retry, err := types.EncodePutCommandWithClientID("req-2", "client-put-1", "k", "v2", 0)
	if err != nil {
		t.Fatalf("EncodePutCommandWithClientID: %v", err)
	}
	waitCh := a.RegisterWaiter("req-2")
	if err := a.Apply([]raftpb.Entry{{Index: 2, Type: raftpb.EntryNormal, Data: retry}}); err != nil {
		t.Fatalf("Apply(retry): %v", err)
	}
	select {
	case res := <-waitCh:
		if res.Err != nil {
			t.Fatalf("重复请求的等待者收到错误: %v", res.Err)
		}
	default:
		t.Fatal("重复请求的等待者没有被通知")
	}

	if got, _ := a.Get("k"); got != "v1" {
		t.Fatalf("Get(k) = %q, want v1：重复的 PUT 被再次执行了", got)
	}
}

// TestApplyTxnIdempotentAcrossRetries 验证重复的事务不会被重新求值。
//
// 这是最危险的场景：第一次执行把 balance 从 100 改成 90，重试时 compare
// （balance == 100）已经不成立，如果重新执行就会走 failure 分支把值改成 80，
// 相当于一次重试改坏了数据。去重生效时必须返回第一次的 Succeeded=true，
// 并保持 balance=90。
func TestApplyTxnIdempotentAcrossRetries(t *testing.T) {
	a := newTestApplier(t)

	seed, err := types.EncodePutCommand("seed", "balance", "100", 0)
	if err != nil {
		t.Fatalf("EncodePutCommand(seed): %v", err)
	}
	if err := a.Apply([]raftpb.Entry{{Index: 1, Type: raftpb.EntryNormal, Data: seed}}); err != nil {
		t.Fatalf("Apply(seed): %v", err)
	}

	newTxn := func(requestID string) []byte {
		t.Helper()
		data, err := types.EncodeTxnCommand(types.TxnCommand{
			RequestID:       requestID,
			ClientRequestID: "client-txn-1",
			Compares:        []types.Compare{{Key: "balance", Op: "==", Value: "100"}},
			Success:         []types.Operation{{Op: "PUT", Key: "balance", Value: "90"}},
			Failure:         []types.Operation{{Op: "PUT", Key: "balance", Value: "80"}},
		})
		if err != nil {
			t.Fatalf("EncodeTxnCommand(%s): %v", requestID, err)
		}
		return data
	}

	applyTxn := func(requestID string, index uint64) types.Result {
		t.Helper()
		waitCh := a.RegisterWaiter(requestID)
		if err := a.Apply([]raftpb.Entry{{Index: index, Type: raftpb.EntryNormal, Data: newTxn(requestID)}}); err != nil {
			t.Fatalf("Apply(%s): %v", requestID, err)
		}
		select {
		case res := <-waitCh:
			return res
		default:
			t.Fatalf("waiter %s 没有被通知", requestID)
			return types.Result{}
		}
	}

	if res := applyTxn("txn-1", 2); res.Err != nil || !res.Succeeded {
		t.Fatalf("第一次事务结果 = %+v, want Succeeded=true", res)
	}
	if got, _ := a.Get("balance"); got != "90" {
		t.Fatalf("第一次事务后 balance = %q, want 90", got)
	}

	// 重试：compare 已经不再成立。去重生效时应返回第一次的结果，而不是重新求值。
	if res := applyTxn("txn-2", 3); res.Err != nil || !res.Succeeded {
		t.Fatalf("重试事务结果 = %+v, want Succeeded=true（第一次的结果）", res)
	}
	if got, _ := a.Get("balance"); got != "90" {
		t.Fatalf("重试后 balance = %q, want 90：重复的事务被重新求值了", got)
	}
}

// TestApplyIdempotentWithinBatch 验证同一条重试请求与首次请求落在同一批日志里时，
// 也只会执行一次。批内去重必须在进入 ApplyBatch 之前完成，否则两条日志会一起执行。
func TestApplyIdempotentWithinBatch(t *testing.T) {
	a := newTestApplier(t)

	first, err := types.EncodePutCommandWithClientID("req-1", "client-batch-1", "k", "v1", 0)
	if err != nil {
		t.Fatalf("EncodePutCommandWithClientID: %v", err)
	}
	retry, err := types.EncodePutCommandWithClientID("req-2", "client-batch-1", "k", "v2", 0)
	if err != nil {
		t.Fatalf("EncodePutCommandWithClientID: %v", err)
	}

	wait1 := a.RegisterWaiter("req-1")
	wait2 := a.RegisterWaiter("req-2")
	entries := []raftpb.Entry{
		{Index: 1, Type: raftpb.EntryNormal, Data: first},
		{Index: 2, Type: raftpb.EntryNormal, Data: retry},
	}
	if err := a.Apply(entries); err != nil {
		t.Fatalf("Apply(batch): %v", err)
	}

	for name, ch := range map[string]chan types.Result{"req-1": wait1, "req-2": wait2} {
		select {
		case res := <-ch:
			if res.Err != nil {
				t.Fatalf("waiter %s 收到错误: %v", name, res.Err)
			}
		default:
			t.Fatalf("waiter %s 没有被通知", name)
		}
	}
	if got, _ := a.Get("k"); got != "v1" {
		t.Fatalf("Get(k) = %q, want v1：同批内的重复 PUT 被执行了", got)
	}
}

// TestSnapshotCarriesIdempotentState 验证快照会带上幂等表。
//
// 只靠快照追赶的节点没有应用过快照之前的日志。如果快照不携带客户端请求 ID，
// 它遇到"原日志在快照之前、重试日志在快照之后"的重复请求时会重新执行，
// 而其他节点会跳过，导致状态机分歧。
func TestSnapshotCarriesIdempotentState(t *testing.T) {
	a := newTestApplier(t)

	first, err := types.EncodePutCommandWithClientID("req-1", "client-snap-1", "k", "v1", 0)
	if err != nil {
		t.Fatalf("EncodePutCommandWithClientID: %v", err)
	}
	if err := a.Apply([]raftpb.Entry{{Index: 1, Type: raftpb.EntryNormal, Data: first}}); err != nil {
		t.Fatalf("Apply(first): %v", err)
	}

	snapData, err := a.GetSnapshot()
	if err != nil {
		t.Fatalf("GetSnapshot: %v", err)
	}

	// b 只通过快照追赶，没有见过 Index=1 的原始日志。
	b := newTestApplier(t)
	if err := b.ApplySnapshot(raftpb.Snapshot{Data: snapData}); err != nil {
		t.Fatalf("ApplySnapshot: %v", err)
	}

	// 快照之后到达的重试日志：幂等表随快照恢复后必须跳过它。
	retry, err := types.EncodePutCommandWithClientID("req-2", "client-snap-1", "k", "v2", 0)
	if err != nil {
		t.Fatalf("EncodePutCommandWithClientID: %v", err)
	}
	waitCh := b.RegisterWaiter("req-2")
	if err := b.Apply([]raftpb.Entry{{Index: 2, Type: raftpb.EntryNormal, Data: retry}}); err != nil {
		t.Fatalf("Apply(retry): %v", err)
	}
	select {
	case res := <-waitCh:
		if res.Err != nil {
			t.Fatalf("重复请求的等待者收到错误: %v", res.Err)
		}
	default:
		t.Fatal("重复请求的等待者没有被通知")
	}

	if got, _ := b.Get("k"); got != "v1" {
		t.Fatalf("Get(k) = %q, want v1：快照恢复后重复的 PUT 被再次执行了", got)
	}
}

// TestRestoreIdempotentDoesNotTouchMVCC 验证重启场景：bbolt 比快照新时只恢复
// 幂等表，不能覆盖本地更新的状态机数据，同时仍能识别快照之前的重复请求。
func TestRestoreIdempotentDoesNotTouchMVCC(t *testing.T) {
	a := newTestApplier(t)

	first, err := types.EncodePutCommandWithClientID("req-1", "client-restart-1", "k", "v1", 0)
	if err != nil {
		t.Fatalf("EncodePutCommandWithClientID: %v", err)
	}
	if err := a.Apply([]raftpb.Entry{{Index: 1, Type: raftpb.EntryNormal, Data: first}}); err != nil {
		t.Fatalf("Apply(first): %v", err)
	}
	snapData, err := a.GetSnapshot()
	if err != nil {
		t.Fatalf("GetSnapshot: %v", err)
	}

	// b 模拟重启后 bbolt 比快照新的节点：本地已有更新的 k=local。
	b := newTestApplier(t)
	local, err := types.EncodePutCommand("local", "k", "local", 0)
	if err != nil {
		t.Fatalf("EncodePutCommand(local): %v", err)
	}
	if err := b.Apply([]raftpb.Entry{{Index: 10, Type: raftpb.EntryNormal, Data: local}}); err != nil {
		t.Fatalf("Apply(local): %v", err)
	}

	if err := b.RestoreIdempotentFromSnapshot(snapData); err != nil {
		t.Fatalf("RestoreIdempotentFromSnapshot: %v", err)
	}
	if got, _ := b.Get("k"); got != "local" {
		t.Fatalf("Get(k) = %q, want local：只恢复幂等表时不应覆盖 MVCC 状态", got)
	}

	// 快照之前的请求重试：幂等表已恢复，必须跳过。
	retry, err := types.EncodePutCommandWithClientID("req-2", "client-restart-1", "k", "v2", 0)
	if err != nil {
		t.Fatalf("EncodePutCommandWithClientID: %v", err)
	}
	waitCh := b.RegisterWaiter("req-2")
	if err := b.Apply([]raftpb.Entry{{Index: 11, Type: raftpb.EntryNormal, Data: retry}}); err != nil {
		t.Fatalf("Apply(retry): %v", err)
	}
	select {
	case res := <-waitCh:
		if res.Err != nil {
			t.Fatalf("重复请求的等待者收到错误: %v", res.Err)
		}
	default:
		t.Fatal("重复请求的等待者没有被通知")
	}
	if got, _ := b.Get("k"); got != "local" {
		t.Fatalf("Get(k) = %q, want local：重复的 PUT 被再次执行了", got)
	}
}
