package mvcc

import (
	"testing"
)

// TestStateDigestSurvivesSnapshot 验证逻辑摘要只由状态内容决定，不受
// 快照恢复时 map 遍历顺序的影响。
//
// ApplySnapshot 会遍历 gob 解码出来的 map 来重建桶，Go 的 map 遍历顺序
// 每次运行都不同；如果摘要依赖遍历顺序，这个测试会随机失败。
func TestStateDigestSurvivesSnapshot(t *testing.T) {
	src := newTestMVCC(t)

	if err := src.Put("a", "1", 1); err != nil {
		t.Fatalf("Put(a,1): %v", err)
	}
	if err := src.Put("b", "2", 2); err != nil {
		t.Fatalf("Put(b,2): %v", err)
	}
	if err := src.Put("a", "3", 3); err != nil {
		t.Fatalf("Put(a,3): %v", err)
	}
	// 墓碑也必须参与摘要：删除过的 key 和从未存在过的 key 不是同一种状态。
	if _, _, err := src.ApplyBatch([]Entry{{Index: 4, Op: "DELETE", Key: "b"}}); err != nil {
		t.Fatalf("DELETE b: %v", err)
	}
	if err := src.GrantLease(7, 30, 1_000, 5); err != nil {
		t.Fatalf("GrantLease: %v", err)
	}
	if _, _, err := src.ApplyBatch([]Entry{{Index: 6, Op: "PUT", Key: "c", Value: "v", LeaseID: 7}}); err != nil {
		t.Fatalf("PUT c lease=7: %v", err)
	}
	if _, err := src.UpsertMember(1, "127.0.0.1:8001", "127.0.0.1:10001"); err != nil {
		t.Fatalf("UpsertMember(1): %v", err)
	}
	if _, err := src.UpsertMember(2, "127.0.0.1:8002", "127.0.0.1:10002"); err != nil {
		t.Fatalf("UpsertMember(2): %v", err)
	}

	want, err := src.StateDigest()
	if err != nil {
		t.Fatalf("src.StateDigest: %v", err)
	}

	snap, err := src.GetSnapshot()
	if err != nil {
		t.Fatalf("GetSnapshot: %v", err)
	}
	dst := newTestMVCC(t)
	if err := dst.ApplySnapshot(snap); err != nil {
		t.Fatalf("ApplySnapshot: %v", err)
	}

	got, err := dst.StateDigest()
	if err != nil {
		t.Fatalf("dst.StateDigest: %v", err)
	}
	if got != want {
		t.Fatalf("快照恢复后摘要不一致:\n src = %+v\n dst = %+v", want, got)
	}
	if want.Keys != 2 || want.Leases != 1 || want.Members != 2 {
		t.Fatalf("摘要计数 = %+v，期望 Keys=2, Leases=1, Members=2", want)
	}

	// 重复计算必须稳定（游标顺序、哈希输入都不能带随机性）。
	again, err := src.StateDigest()
	if err != nil {
		t.Fatalf("src.StateDigest (second call): %v", err)
	}
	if again != want {
		t.Fatalf("同一状态两次摘要不同:\n first = %+v\nsecond = %+v", want, again)
	}
}

// TestStateDigestDetectsDivergence 验证摘要能发现两个节点内容不同。
func TestStateDigestDetectsDivergence(t *testing.T) {
	a := newTestMVCC(t)
	b := newTestMVCC(t)

	for _, m := range []*MVCC{a, b} {
		if err := m.Put("k", "same", 1); err != nil {
			t.Fatalf("Put(k): %v", err)
		}
	}

	da, err := a.StateDigest()
	if err != nil {
		t.Fatalf("a.StateDigest: %v", err)
	}
	db, err := b.StateDigest()
	if err != nil {
		t.Fatalf("b.StateDigest: %v", err)
	}
	if da != db {
		t.Fatalf("相同逻辑状态摘要不同: a=%+v b=%+v", da, db)
	}

	if err := b.Put("k", "different", 2); err != nil {
		t.Fatalf("b.Put(k): %v", err)
	}
	db, err = b.StateDigest()
	if err != nil {
		t.Fatalf("b.StateDigest after write: %v", err)
	}
	if da == db {
		t.Fatalf("不同状态得到相同摘要: %+v", da)
	}
}
