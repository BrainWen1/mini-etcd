package backend

import (
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"
)

// newTestBackend 打开一个测试用的 Backend。
// 后台刷盘间隔/阈值由调用方指定，方便把两条触发路径隔离开来。
func newTestBackend(t *testing.T, interval time.Duration, threshold int64) *Backend {
	t.Helper()
	be, err := newBackend(t.TempDir(), interval, threshold)
	if err != nil {
		t.Fatalf("newBackend: %v", err)
	}
	t.Cleanup(func() {
		if err := be.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
	})
	return be
}

// put 在独立写事务里写入一个键值对。
func put(t *testing.T, be *Backend, key, value string) {
	t.Helper()
	if err := be.Update(func(tx WriteTx) error {
		return tx.Put(DataBucket, []byte(key), []byte(value))
	}); err != nil {
		t.Fatalf("Put(%q): %v", key, err)
	}
}

// waitFor 轮询等待条件成立，避免依赖固定 sleep 导致测试变慢或抖动。
func waitFor(t *testing.T, timeout time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatalf("等待 %s 超时 (%s)", what, timeout)
}

// longInterval / hugeThreshold 让后台 syncLoop 在测试期间永远不触发，
// 这样 SyncCount 的变化只可能来自被测代码主动调用的 Sync/ForceSync。
const (
	longInterval  = time.Hour
	hugeThreshold = int64(1) << 40
)

// TestForceSyncAlwaysSyncs 是本次改动最关键的回归测试。
//
// ForceSync 的职责是“无条件保证已提交的数据落盘”，快照落盘后截断 WAL 之前
// 依赖它。而 dirtyBytes 只是启发式计数（ClearBucket 不记账、计数在提交之后才
// 累加），为 0 时也完全可能有未刷盘的数据。如果 ForceSync 复用 Sync 的
// “dirtyBytes==0 就提前返回”，就会在真正需要它的时候变成空操作。
func TestForceSyncAlwaysSyncs(t *testing.T) {
	be := newTestBackend(t, longInterval, hugeThreshold)

	if got := be.SyncCount(); got != 0 {
		t.Fatalf("初始 SyncCount = %d，期望 0", got)
	}

	// 没有任何写入，dirtyBytes 为 0，但 ForceSync 仍然必须真正执行 fdatasync。
	if err := be.ForceSync(); err != nil {
		t.Fatalf("ForceSync: %v", err)
	}
	if got := be.SyncCount(); got != 1 {
		t.Fatalf("dirtyBytes==0 时 ForceSync 没有真正刷盘，SyncCount = %d，期望 1", got)
	}

	// 连续调用每次都刷：快照路径可能在没有新写入的情况下再次触发。
	if err := be.ForceSync(); err != nil {
		t.Fatalf("ForceSync: %v", err)
	}
	if got := be.SyncCount(); got != 2 {
		t.Fatalf("第二次 ForceSync 后 SyncCount = %d，期望 2", got)
	}
}

// TestSyncSkipsWhenClean 验证后台路径不会在空闲时空转 fdatasync。
func TestSyncSkipsWhenClean(t *testing.T) {
	be := newTestBackend(t, longInterval, hugeThreshold)

	if err := be.Sync(); err != nil {
		t.Fatalf("Sync: %v", err)
	}
	if got := be.SyncCount(); got != 0 {
		t.Fatalf("没有脏数据时 Sync 不应该刷盘，SyncCount = %d", got)
	}
}

// TestUpdateCountsDirtyBytesAndSyncFlushes 验证写事务会被记账，Sync 之后清零。
func TestUpdateCountsDirtyBytesAndSyncFlushes(t *testing.T) {
	be := newTestBackend(t, longInterval, hugeThreshold)

	put(t, be, "k", "value")
	if got := be.dirtyBytes.Load(); got != int64(len("k")+len("value")) {
		t.Fatalf("dirtyBytes = %d，期望 %d", got, len("k")+len("value"))
	}

	if err := be.Sync(); err != nil {
		t.Fatalf("Sync: %v", err)
	}
	if got := be.dirtyBytes.Load(); got != 0 {
		t.Fatalf("Sync 之后 dirtyBytes = %d，期望 0", got)
	}
	if got := be.SyncCount(); got != 1 {
		t.Fatalf("SyncCount = %d，期望 1", got)
	}
}

// TestDeleteCountsDirtyBytes 验证删除也计入脏数据（会改动 B+ 树结构）。
func TestDeleteCountsDirtyBytes(t *testing.T) {
	be := newTestBackend(t, longInterval, hugeThreshold)

	put(t, be, "k", "v")
	if err := be.Sync(); err != nil {
		t.Fatalf("Sync: %v", err)
	}
	if got := be.dirtyBytes.Load(); got != 0 {
		t.Fatalf("Sync 之后 dirtyBytes = %d，期望 0", got)
	}

	if err := be.Update(func(tx WriteTx) error {
		return tx.DeleteKeyInBucket(DataBucket, []byte("k"))
	}); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	if got := be.dirtyBytes.Load(); got != int64(len("k")) {
		t.Fatalf("删除后 dirtyBytes = %d，期望 %d", got, len("k"))
	}
}

// TestRolledBackUpdateNotCounted 验证回滚的事务不记账。
//
// 计数放在事务提交之后（而不是 Put 内部）的一个直接收益：失败的批量应用
// 不会被当成脏数据，也不会无谓地触发刷盘。
func TestRolledBackUpdateNotCounted(t *testing.T) {
	be := newTestBackend(t, longInterval, hugeThreshold)

	boom := errors.New("boom")
	err := be.Update(func(tx WriteTx) error {
		if err := tx.Put(DataBucket, []byte("k"), []byte("v")); err != nil {
			return err
		}
		return boom
	})
	if !errors.Is(err, boom) {
		t.Fatalf("Update error = %v，期望 %v", err, boom)
	}

	if got := be.dirtyBytes.Load(); got != 0 {
		t.Fatalf("回滚事务仍然计入了脏数据 dirtyBytes = %d", got)
	}
}

// TestThresholdTriggersBackgroundSync 覆盖“脏数据超过字节阈值立即刷盘”的路径。
//
// 时间间隔设为 1 小时，确保 SyncCount 的变化只能来自阈值通知。
func TestThresholdTriggersBackgroundSync(t *testing.T) {
	be := newTestBackend(t, longInterval, 64)

	payload := make([]byte, 128)
	for i := range payload {
		payload[i] = 'x'
	}
	put(t, be, "k", string(payload))

	waitFor(t, 5*time.Second, "阈值触发刷盘", func() bool {
		return be.SyncCount() >= 1 && be.dirtyBytes.Load() == 0
	})
}

// TestPeriodicSyncFlushesDirtyBytes 覆盖“定时刷盘”的路径（阈值设得极大）。
func TestPeriodicSyncFlushesDirtyBytes(t *testing.T) {
	be := newTestBackend(t, 5*time.Millisecond, hugeThreshold)

	put(t, be, "k", "v")

	waitFor(t, 5*time.Second, "定时刷盘", func() bool {
		return be.SyncCount() >= 1 && be.dirtyBytes.Load() == 0
	})
}

// TestAddDirtyBytesNeverBlocks 验证通知是丢弃式的：syncChan 缓冲满了也不能阻塞写入路径。
func TestAddDirtyBytesNeverBlocks(t *testing.T) {
	// 后台循环用 1 小时才醒一次，syncChan 一旦被填满就没人消费。
	be := newTestBackend(t, longInterval, 1)

	done := make(chan struct{})
	go func() {
		defer close(done)
		for range 100_000 {
			be.AddDirtyBytes(1)
		}
	}()

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("AddDirtyBytes 被阻塞：syncChan 满时没有走 default 分支")
	}
}

// TestCloseFlushesAndIsIdempotent 验证优雅关闭会无条件刷盘，并且可以重复调用。
//
// bbolt 的 DB.Close() 只 munmap + close(fd)，不会 fsync；NoSync 模式下最后一次
// 提交的数据可能还在页缓存里，关闭前必须自己刷一次。
func TestCloseFlushesAndIsIdempotent(t *testing.T) {
	be, err := newBackend(t.TempDir(), longInterval, hugeThreshold)
	if err != nil {
		t.Fatalf("newBackend: %v", err)
	}

	put(t, be, "k", "v")
	if got := be.dirtyBytes.Load(); got == 0 {
		t.Fatal("Put 之后 dirtyBytes 不应为 0")
	}

	if err := be.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if got := be.SyncCount(); got != 1 {
		t.Fatalf("Close 没有刷盘，SyncCount = %d，期望 1", got)
	}

	// 第二次关闭必须是幂等的，不能 panic（旧实现会重复 close(chan)）。
	if err := be.Close(); err != nil {
		t.Fatalf("重复 Close 返回错误: %v", err)
	}
	if got := be.SyncCount(); got != 1 {
		t.Fatalf("重复 Close 不应再次刷盘，SyncCount = %d", got)
	}
}

// TestSyncAfterCloseReturnsErrClosed 验证关闭后的刷盘请求会得到明确错误。
//
// 关闭流程里 Raft 循环可能还有一次迟到的 ForceSync；如果直接对已经
// munmap 的数据库调用 fdatasync，bbolt 会在 nil 文件句柄上 panic。
func TestSyncAfterCloseReturnsErrClosed(t *testing.T) {
	be, err := newBackend(t.TempDir(), longInterval, hugeThreshold)
	if err != nil {
		t.Fatalf("newBackend: %v", err)
	}
	if err := be.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	if err := be.Sync(); !errors.Is(err, ErrClosed) {
		t.Fatalf("Sync after Close = %v，期望 ErrClosed", err)
	}
	if err := be.ForceSync(); !errors.Is(err, ErrClosed) {
		t.Fatalf("ForceSync after Close = %v，期望 ErrClosed", err)
	}
}

// TestConcurrentUpdatesAndSync 用 -race 跑一遍“写入 + 后台刷盘 + 主动刷盘”的交错执行。
func TestConcurrentUpdatesAndSync(t *testing.T) {
	be := newTestBackend(t, time.Millisecond, 1024)

	var wg sync.WaitGroup
	for i := range 4 {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			for j := range 50 {
				key := fmt.Sprintf("k-%d-%d", i, j)
				if err := be.Update(func(tx WriteTx) error {
					return tx.Put(DataBucket, []byte(key), []byte("v"))
				}); err != nil {
					t.Errorf("Update(%s): %v", key, err)
					return
				}
				if err := be.ForceSync(); err != nil {
					t.Errorf("ForceSync: %v", err)
					return
				}
			}
		}(i)
	}
	wg.Wait()
}

// TestDataSurvivesReopen 验证 NoSync 模式下关闭再打开不会丢数据。
func TestDataSurvivesReopen(t *testing.T) {
	dir := t.TempDir()

	be, err := newBackend(dir, longInterval, hugeThreshold)
	if err != nil {
		t.Fatalf("newBackend: %v", err)
	}
	put(t, be, "k", "v")
	if err := be.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	be2, err := newBackend(dir, longInterval, hugeThreshold)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	t.Cleanup(func() { _ = be2.Close() })

	var got string
	if err := be2.View(func(tx ReadTx) error {
		got = string(tx.Get(DataBucket, []byte("k")))
		return nil
	}); err != nil {
		t.Fatalf("View: %v", err)
	}
	if got != "v" {
		t.Fatalf("重开后 Get(k) = %q，期望 %q", got, "v")
	}
}
