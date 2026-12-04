package backend

import (
	"encoding/binary"
	"errors"
	"fmt"
	"log"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"go.etcd.io/bbolt"
)

// Bucket 名称
var (
	MetaBucket         = []byte("meta")          // 存 consistentIndex, revision 等元数据 ("RevisionKey" -> "67")
	DataBucket         = []byte("data")          // 存带 revision 的 KV 数据 ("key_RevisionKey" -> "mini-etcd")
	DataRevisionBucket = []byte("data_revision") // 存每个 key 的 revision ("key" -> "67")

	LeaseBucket       = []byte("lease")         // LeaseID -> [TTL(8字节) + ExpireTime(8字节)]
	LeaseKeyBucket    = []byte("lease_key")     // LeaseID -> JSON序列化的 []string (绑定的 Key 列表)
	LeaseKeyRevBucket = []byte("lease_key_rev") // Key -> LeaseID(8字节)，用于删除/改绑时反查所属租约
)

const (
	ConsistentIndexKey = "consistentIndex" // 存储一致性索引的键名
	RevisionKey        = "revision"        // 存储全局 revision 的键名

	syncTimeInterval   = 500 * time.Millisecond // 定期同步状态机到磁盘的时间间隔
	syncBytesThreshold = 32 * 1024 * 1024       // 脏数据量超过 32MB 时强制同步状态机到磁盘
)

// GetKeyWithRevision 生成带 revision 的 key，用于存储在 DataBucket 中
func GetKeyWithRevision(key string, revision uint64) []byte {
	keyBytes := []byte(key)
	// 分配 len(key) + 1 (分隔符) + 8 (revision) 字节的切片
	res := make([]byte, len(keyBytes)+1+8)
	copy(res, keyBytes)

	res[len(keyBytes)] = 0 // \x00 分隔符
	// 将 revision 的 8 字节大端序直接写在后边
	binary.BigEndian.PutUint64(res[len(keyBytes)+1:], revision)
	return res
}

// ErrClosed 表示 Backend 已经关闭，不能再刷盘。
var ErrClosed = errors.New("backend: closed")

// Backend 封装底层的 bbolt
type Backend struct {
	db *bbolt.DB

	// syncInterval / syncThreshold 由 NewBackend 用下面的常量初始化；
	// 拆成字段是为了让测试能用更短的时间间隔、更小的字节阈值覆盖后台同步逻辑。
	syncInterval  time.Duration
	syncThreshold int64

	// dirtyBytes 是“已提交、但还没 fsync”的字节数，仅作为后台刷盘的启发式触发条件。
	// 它不等价于“磁盘上是最新数据”：ClearBucket 不记账，计数也可能略晚于事务提交。
	// 因此任何要求数据必须落盘的场景（截断 WAL 前、关闭前）都必须走 ForceSync。
	dirtyBytes atomic.Int64
	// syncCount 是成功执行 fdatasync 的次数，供监控与测试观察实际刷盘行为。
	syncCount atomic.Uint64

	syncChan chan struct{}
	stopc    chan struct{}
	donec    chan struct{}

	// syncMu 保护 closed 和 db.Sync()：Close 会先拿到写锁再关闭 db，
	// 避免后台 syncLoop / 快照路径对已经关闭（db.file 为 nil）的数据库刷盘而 panic。
	syncMu    sync.RWMutex
	closed    bool
	closeOnce sync.Once
	closeErr  error
}

// NewBackend 打开或创建数据库，并初始化 Bucket
func NewBackend(path string) (*Backend, error) {
	return newBackend(path, syncTimeInterval, syncBytesThreshold)
}

// newBackend 是 NewBackend 的实现，允许调用方自定义刷盘间隔与字节阈值（测试用）。
func newBackend(path string, syncInterval time.Duration, syncThreshold int64) (*Backend, error) {
	db, err := bbolt.Open(filepath.Join(path, "bolt.db"), 0600, &bbolt.Options{ // 0600 权限，只有当前用户可读写
		// 关闭 bbolt 每次 Commit 之后的 fdatasync：提交只把脏页 write 到文件，
		// 刷盘交给后台 syncLoop 按时间/字节阈值批量完成，写吞吐因此显著提升。
		//
		// 代价是掉电时可能丢失最近一个同步周期内的写入（进程崩溃/被 kill 不会丢，
		// 页缓存仍然有效）。正确性由两点保证：
		//   1. WAL 在快照落盘之前不会删除，丢失的状态机数据可以从 WAL 重放；
		//   2. 截断 WAL 之前一定先 ForceSync，保证状态机不落后于被删掉的日志。
		// 所以这里只影响掉电时最多回退多久，不影响已确认写入的最终一致。
		NoSync: true,
	})
	if err != nil {
		return nil, err
	}

	// 初始化：确保所有 Bucket 存在
	err = db.Update(func(tx *bbolt.Tx) error {
		// 如果 Bucket 不存在就创建，存在就返回已存在的 Bucket
		if _, err := tx.CreateBucketIfNotExists(MetaBucket); err != nil {
			log.Printf("Failed to create Meta bucket: %v", err)
			return err
		}
		if _, err := tx.CreateBucketIfNotExists(DataBucket); err != nil {
			log.Printf("Failed to create Data bucket: %v", err)
			return err
		}
		if _, err := tx.CreateBucketIfNotExists(DataRevisionBucket); err != nil {
			log.Printf("Failed to create DataRevision bucket: %v", err)
			return err
		}
		if _, err := tx.CreateBucketIfNotExists(LeaseBucket); err != nil {
			log.Printf("Failed to create Lease bucket: %v", err)
			return err
		}
		if _, err := tx.CreateBucketIfNotExists(LeaseKeyBucket); err != nil {
			log.Printf("Failed to create LeaseKey bucket: %v", err)
			return err
		}
		if _, err := tx.CreateBucketIfNotExists(LeaseKeyRevBucket); err != nil {
			log.Printf("Failed to create LeaseKeyRev bucket: %v", err)
			return err
		}
		return nil
	})
	if err != nil {
		db.Close() // 释放资源
		return nil, err
	}

	be := &Backend{
		db:            db,
		syncInterval:  syncInterval,
		syncThreshold: syncThreshold,
		syncChan:      make(chan struct{}, 1), // 带缓冲，避免阻塞
		stopc:         make(chan struct{}),
		donec:         make(chan struct{}),
	}
	go be.syncLoop() // 启动后台同步协程
	return be, nil
}

// Close 关闭数据库。关闭前会无条件刷盘，并且是幂等的（重复调用返回第一次的结果）。
func (b *Backend) Close() error {
	b.closeOnce.Do(func() {
		close(b.stopc) // 关闭 stopc，通知 syncLoop 退出
		<-b.donec      // 等待 syncLoop 退出：之后不会再有后台 Sync 和 Close 抢数据库

		b.syncMu.Lock()
		defer b.syncMu.Unlock()
		b.closed = true // 之后再到达的 Sync/ForceSync 直接返回 ErrClosed
		// bbolt 的 DB.Close() 只做 munmap + close(fd)，不会 fsync；NoSync 模式下
		// 最后一次 Commit 的数据可能还停在内核页缓存里，不刷盘就会在掉电时丢失。
		if err := b.db.Sync(); err != nil {
			log.Printf("[backend] final sync before close failed: %v", err)
			b.closeErr = err
		} else {
			b.syncCount.Add(1)
		}
		if err := b.db.Close(); err != nil && b.closeErr == nil {
			b.closeErr = err
		}
	})
	return b.closeErr
}

// syncLoop 按时间间隔和字节阈值把脏数据刷到磁盘。
func (b *Backend) syncLoop() {
	defer close(b.donec)                     // 退出时关闭 donec，通知外部 goroutine 已退出
	ticker := time.NewTicker(b.syncInterval) // 定期检查脏数据量
	defer ticker.Stop()

	for {
		select {
		case <-b.stopc:
			// 退出前的最后一次刷盘由 Close 无条件完成：这里不能依赖 dirtyBytes 计数，
			// 否则计数为 0 时会漏掉还没刷下去的数据。
			return
		case <-ticker.C:
			if b.dirtyBytes.Load() > 0 {
				if err := b.Sync(); err != nil {
					log.Printf("[backend] periodic sync failed: %v", err)
				}
			}
		case <-b.syncChan:
			if err := b.Sync(); err != nil {
				log.Printf("[backend] threshold sync failed: %v", err)
			}
		}
	}
}

// Sync 把脏数据刷到磁盘。只有确实累计到脏数据时才会真正执行 fdatasync，供后台循环使用。
//
// 需要“一定落盘”语义时请用 ForceSync：dirtyBytes 为 0 并不代表数据库文件已是最新。
func (b *Backend) Sync() error {
	b.syncMu.RLock()
	defer b.syncMu.RUnlock()
	if b.closed {
		return ErrClosed
	}

	n := b.dirtyBytes.Swap(0)
	if n == 0 { // 没有脏数据就不刷盘，避免无谓的 fdatasync
		return nil
	}
	if err := b.db.Sync(); err != nil {
		// 刷盘失败就把计数还回去，下一轮继续重试，避免数据被无声地当成已同步
		b.dirtyBytes.Add(n)
		return err
	}
	b.syncCount.Add(1)
	return nil
}

// ForceSync 无条件把 bbolt 已提交的页刷到磁盘。
//
// 不能复用 Sync：dirtyBytes 只是启发式计数（ClearBucket 不记账、计数在事务提交
// 之后才累加，都可能为 0），为 0 不代表文件已经是最新数据。快照落盘后截断 WAL
// 之前必须调用它，否则掉电会让状态机停在快照之前，而已被删除的 WAL 无法重放。
func (b *Backend) ForceSync() error {
	b.syncMu.RLock()
	defer b.syncMu.RUnlock()
	if b.closed {
		return ErrClosed
	}

	// 拿到脏数据计数后直接清零，避免和后台 syncLoop 冲突时重复刷盘。
	n := b.dirtyBytes.Swap(0)
	if err := b.db.Sync(); err != nil {
		// 刷盘失败就把计数还回去，下一轮继续重试，避免数据被无声地当成已同步
		b.dirtyBytes.Add(n)
		return err
	}
	b.syncCount.Add(1)
	return nil
}

// SyncCount 返回成功执行 fdatasync 的累计次数，供监控与测试观察实际刷盘行为。
func (b *Backend) SyncCount() uint64 {
	return b.syncCount.Load()
}

// AddDirtyBytes 累加脏数据量；超过阈值时非阻塞地通知 syncLoop 立即刷盘。
//
// 计数只用于决定“何时刷”，不能用来判断“是否已经刷过”（见 ForceSync 的说明）。
func (b *Backend) AddDirtyBytes(n int64) {
	if n <= 0 {
		return
	}
	if b.dirtyBytes.Add(n) >= b.syncThreshold {
		select {
		case b.syncChan <- struct{}{}: // 非阻塞通知，防止并发阻塞
		default: // 已经有一次待处理的刷盘通知，不重复排队
		}
	}
}

// ReadTx 定义只读事务的方法（供 MVCC 读使用）
type ReadTx interface {
	Get(bucket, key []byte) []byte
	GetCursor(bucket []byte) *bbolt.Cursor
	GetAllFromBucket(bucket []byte) (map[string][]byte, error)
}

// WriteTx 定义读写事务的方法（供 MVCC 写使用）
type WriteTx interface {
	ReadTx // 读写事务通常也需要读
	Put(bucket, key, value []byte) error
	DeleteKeyInBucket(bucket, key []byte) error
	ClearBucket(bucket []byte) error
}

// View 开启一个只读事务
func (b *Backend) View(fn func(tx ReadTx) error) error {
	return b.db.View(func(btx *bbolt.Tx) error {
		return fn(&txWrapper{tx: btx})
	})
}

// Update 开启一个读写事务。
//
// 本事务写入的字节数在事务提交成功之后才累加到 dirtyBytes：bbolt 是在 fn
// 返回之后才把脏页 write 到文件的，如果在 Put 里就计数，后台 Sync 可能在这笔
// 数据还没写下去时就把计数清零，导致它再也不会被刷盘。
func (b *Backend) Update(fn func(tx WriteTx) error) error {
	var dirty int64 // 本事务写入的字节数，提交成功后累加到脏数据计数
	if err := b.db.Update(func(btx *bbolt.Tx) error {
		return fn(&txWrapper{tx: btx, dirty: &dirty})
	}); err != nil {
		return err
	}
	// 事务成功，累加本事务写入的字节数到脏数据计数
	b.AddDirtyBytes(dirty)
	return nil
}

// 内部封装，把 bbolt.Tx 包装成接口，提供 Bucket 操作
type txWrapper struct {
	tx *bbolt.Tx
	// dirty 累计本事务写入的字节数，只有写事务才会带上（View 时为 nil）
	dirty *int64
}

// Get 获取指定 bucket 下的 key 的值
func (t *txWrapper) Get(bucket, key []byte) []byte {
	b := t.tx.Bucket(bucket)
	if b == nil {
		return nil
	}
	val := b.Get(key)
	if val == nil {
		return nil
	}
	// bbolt 的返回的内存只在这个事务内有效，必须拷贝一份出去
	res := make([]byte, len(val))
	copy(res, val)
	return res
}

// GetCursor 获取指定 bucket 的游标
func (t *txWrapper) GetCursor(bucket []byte) *bbolt.Cursor {
	b := t.tx.Bucket(bucket)
	if b == nil {
		return nil
	}
	return b.Cursor()
}

// GetAllFromBucket 获取指定 bucket 下的所有键值对
func (t *txWrapper) GetAllFromBucket(bucket []byte) (map[string][]byte, error) {
	b := t.tx.Bucket(bucket)
	if b == nil {
		return nil, fmt.Errorf("bucket %s not found", bucket)
	}
	result := make(map[string][]byte)
	c := b.Cursor()                                    // 获取游标
	for k, v := c.First(); k != nil; k, v = c.Next() { // 遍历所有键值对
		// 深拷贝
		keyCopy := make([]byte, len(k))
		copy(keyCopy, k)
		valCopy := make([]byte, len(v))
		copy(valCopy, v)
		result[string(keyCopy)] = valCopy
	}
	return result, nil
}

// Put 设置指定 bucket 下的 key 的值
func (t *txWrapper) Put(bucket, key, value []byte) error {
	b := t.tx.Bucket(bucket)
	if b == nil {
		return fmt.Errorf("bucket %s not found", bucket)
	}
	if err := b.Put(key, value); err != nil {
		return err
	}
	if t.dirty != nil {
		*t.dirty += int64(len(key) + len(value)) // 累加脏数据量
	}
	return nil
}

// DeleteKeyInBucket 删除指定 bucket 下的 key
func (t *txWrapper) DeleteKeyInBucket(bucket, key []byte) error {
	b := t.tx.Bucket(bucket)
	if b == nil {
		return fmt.Errorf("bucket %s not found", bucket)
	}
	if err := b.Delete(key); err != nil {
		return err
	}
	if t.dirty != nil {
		// 删除同样会修改 B+ 树结构（页合并/分裂），按 key 长度计入脏数据
		*t.dirty += int64(len(key))
	}
	return nil
}

// ClearBucket 清空指定 bucket 下的所有键值对。
//
// 这里不计入 dirtyBytes：bbolt 不提供“被删除 bucket 占用了多少字节”的廉价查询，
// 而清空之后恢复的数据会用 Put 逐个计入。少算只会让后台刷盘晚一点触发，
// 不会影响正确性——截断 WAL 前的落盘由 ForceSync 无条件保证。
func (t *txWrapper) ClearBucket(bucket []byte) error {
	// 检查 bucket 是否存在
	b := t.tx.Bucket(bucket)
	if b == nil {
		return fmt.Errorf("bucket %s not found", bucket)
	}
	// bbolt 没有直接清空 bucket 的方法，只能删除再创建
	if err := t.tx.DeleteBucket(bucket); err != nil {
		return err
	}
	_, err := t.tx.CreateBucket(bucket)
	return err
}
