package apply

import (
	"encoding/json"
	"testing"

	"mini-etcd/internal/types"
)

// addIdempotentEntry 直接往幂等表里放一条记录，绕过 Apply。
// 测试只关心摘要如何读取这张表，不需要构造完整的 Raft 日志。
func addIdempotentEntry(a *Applier, key string, succeeded bool) {
	a.idempotent.Add(key, &idempotentEntry{
		result: types.Result{Succeeded: succeeded},
		ready:  true,
	})
}

// TestStateDigestIncludesIdempotentOrder 验证幂等表参与完整摘要，
// 并且 LRU 顺序（不是缓存结果）会改变摘要。
func TestStateDigestIncludesIdempotentOrder(t *testing.T) {
	a := newTestApplier(t)
	addIdempotentEntry(a, "PUT:1", false)
	addIdempotentEntry(a, "PUT:2", false)

	b := newTestApplier(t)
	// 相同的 key 集合，相反的插入顺序：LRU 新近度不同。
	addIdempotentEntry(b, "PUT:2", false)
	addIdempotentEntry(b, "PUT:1", false)

	da, err := a.StateDigest()
	if err != nil {
		t.Fatalf("a.StateDigest: %v", err)
	}
	db, err := b.StateDigest()
	if err != nil {
		t.Fatalf("b.StateDigest: %v", err)
	}

	if da.IdempotentKeys != 2 || db.IdempotentKeys != 2 {
		t.Fatalf("IdempotentKeys = %d/%d, want 2/2", da.IdempotentKeys, db.IdempotentKeys)
	}
	// MVCC 状态相同，差异必须完全来自幂等表顺序。
	if da.StateDigest.Hash != db.StateDigest.Hash {
		t.Fatalf("MVCC 摘要不应不同: %s vs %s", da.StateDigest.Hash, db.StateDigest.Hash)
	}
	if da.IdempotentHash == db.IdempotentHash {
		t.Fatalf("幂等表顺序不同，IdempotentHash 却相同: %s", da.IdempotentHash)
	}
	if da.Hash == db.Hash {
		t.Fatalf("完整摘要没有包含幂等表顺序: %s", da.Hash)
	}
}

// TestStateDigestIgnoresIdempotentResult 验证缓存结果不参与哈希。
//
// Txn 的缓存结果在重启重放后可能变成 Succeeded=false，即使第一次走的是
// 成功分支；这是一种已知的、可接受的行为。把它放进摘要会让两个状态机
// 实际一致的节点报出“状态分歧”。
func TestStateDigestIgnoresIdempotentResult(t *testing.T) {
	a := newTestApplier(t)
	addIdempotentEntry(a, "TXN:1", true)

	b := newTestApplier(t)
	addIdempotentEntry(b, "TXN:1", false)

	da, err := a.StateDigest()
	if err != nil {
		t.Fatalf("a.StateDigest: %v", err)
	}
	db, err := b.StateDigest()
	if err != nil {
		t.Fatalf("b.StateDigest: %v", err)
	}

	if da.IdempotentHash != db.IdempotentHash || da.Hash != db.Hash {
		t.Fatalf("幂等表的缓存结果不应影响摘要:\n a = %+v\n b = %+v", da, db)
	}
}

// TestStateDigestJSONShape 锁定 status.json 的字段名。
//
// apply.StateDigest 嵌入 mvcc.StateDigest，两者的 Hash 含义不同：
// 前者覆盖完整状态机，后者只覆盖 MVCC。如果 JSON 里都叫 "hash"，
// 失败现场会出现两个难以区分的字段，所以 MVCC 部分使用 "mvcc_hash"。
func TestStateDigestJSONShape(t *testing.T) {
	d, err := newTestApplier(t).StateDigest()
	if err != nil {
		t.Fatalf("StateDigest: %v", err)
	}
	data, err := json.Marshal(d)
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}

	var raw map[string]json.RawMessage
	if err := json.Unmarshal(data, &raw); err != nil {
		t.Fatalf("Unmarshal: %v", err)
	}
	for _, key := range []string{"hash", "mvcc_hash", "idempotent_hash", "idempotent_keys"} {
		if _, ok := raw[key]; !ok {
			t.Fatalf("status.json 缺少字段 %q: %s", key, data)
		}
	}
	if _, ok := raw["Hash"]; ok {
		t.Fatalf("不应出现大写 Hash（会与组合摘要混淆）: %s", data)
	}
}

// TestStateDigestStableAcrossReads 验证读取摘要本身不会改变 LRU 顺序。
// 如果实现误用 Get（会把 key 提到最近使用），连续两次读取会得到不同摘要，
// quiesce 就永远无法稳定。
func TestStateDigestStableAcrossReads(t *testing.T) {
	a := newTestApplier(t)
	addIdempotentEntry(a, "PUT:1", false)
	addIdempotentEntry(a, "PUT:2", false)

	first, err := a.StateDigest()
	if err != nil {
		t.Fatalf("first StateDigest: %v", err)
	}
	second, err := a.StateDigest()
	if err != nil {
		t.Fatalf("second StateDigest: %v", err)
	}
	if first != second {
		t.Fatalf("连续读取摘要不一致:\n first  = %+v\n second = %+v", first, second)
	}
}
