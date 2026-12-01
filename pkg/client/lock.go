package client

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	etcdpb "mini-etcd/api/proto"
)

const (
	// locked 是写入锁 key 的标记值。比较和写入必须使用同一个值，
	// 否则 compare 条件与写入的值不一致，锁的语义就错了。
	locked = "locked"

	// defaultLeaseTTL 是 Lock 未显式指定 TTL 时使用的租约时长（秒）。
	defaultLeaseTTL = 15
)

var (
	// ErrLockAlreadyHeld 表示 compare 失败：锁已经被别人持有。
	ErrLockAlreadyHeld = errors.New("client: lock is already held")

	// ErrLockNotHeld 表示调用 Unlock 时本地并没有持有锁。
	ErrLockNotHeld = errors.New("client: mutex is not locked")

	// ErrLockLost 表示后台续租失败，租约已经（或即将）过期，锁已经丢失。
	// 此时必须先调用 Unlock 清理本地状态，才能重新 Lock。
	ErrLockLost = errors.New("client: lock was lost, call Unlock before locking again")
)

// Mutex 是一个基于"租约 + Txn compare"实现的分布式锁。
//
// 加锁时先申请一个租约，再用事务原子地检查 key 是否等于 locked：
// 不等于则写入 locked 并绑定租约。释放时撤销租约，服务端会把该租约
// 绑定的 key 写成 Tombstone，相当于删除锁 key。
type Mutex struct {
	cli *Client
	key string

	mu      sync.Mutex // 保护下面的本地状态
	leaseID int64      // 当前持有的租约 ID，0 表示未持锁
	stopC   chan struct{}
	lostC   chan struct{} // 续租失败时关闭，用于通知业务方锁已丢失
	lost    bool          // 标记锁是否已经丢失（后台续租失败）
}

// NewMutex 创建一个新的 Mutex。
//
// 注意：这里不会把 Mutex 注册到 Client；只有 Lock 成功持有锁之后才会注册，
// 这样 Client.Close 只会去释放真正持有的锁。
func NewMutex(cli *Client, key string) *Mutex {
	return &Mutex{
		cli: cli,
		key: key,
	}
}

// Lock 获取锁。key 在 NewMutex 时已经确定，这里只接受可选的 TTL（秒）。
//
// 锁的生命周期与调用方的 ctx 解耦：ctx 只约束"加锁"这一次操作
// （LeaseGrant 和 Txn），加锁成功后由后台协程单独续租。业务方不要在
// Lock 成功后继续依赖 ctx 来维持锁。
func (m *Mutex) Lock(ctx context.Context, ttl ...int64) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.cli.isClosed() {
		// Client 已经 Close，不能再加锁
		return ErrClientClosed
	}
	if m.lost {
		// 后台续租失败，锁已经丢失
		return ErrLockLost
	}
	if m.leaseID != 0 {
		// 本地状态表明已经持有锁，不能重复加锁
		return ErrLockAlreadyHeld
	}

	actualTTL := int64(defaultLeaseTTL)
	if len(ttl) > 0 && ttl[0] > 0 {
		actualTTL = ttl[0]
	}

	// 1. 申请租约。
	leaseID, err := m.cli.LeaseGrant(ctx, actualTTL)
	if err != nil {
		return err
	}

	// revokeLease 用于清理"已申请但最终没有用于加锁"的租约。
	// 必须使用独立的后台 ctx：调用方的 ctx 可能已经取消/超时，
	// 用它撤销会立刻失败，租约只能空转到 TTL 结束。
	revokeLease := func() {
		rctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if rerr := m.cli.LeaseRevoke(rctx, leaseID); rerr != nil {
			// 撤消失败不影响加锁结果的返回，租约最迟会在 TTL 后过期。
			// 但不能静默吞掉：这是排查锁泄漏的重要线索。
			fmt.Printf("Warning: failed to revoke lease %d for lock %q: %v\n", leaseID, m.key, rerr)
		}
	}

	// 2. 用事务原子地抢锁。
	// compare: key 的值 != "locked"（key 不存在时按空串比较，同样满足）。
	// success: 写入 key = "locked"，并绑定刚申请的租约。
	// failure 留空：通过事务返回值判断是否抢锁成功。
	succeeded, err := m.cli.Txn(ctx, []*etcdpb.Compare{
		{
			Key:   m.key,
			Op:    etcdpb.CompareOp_COMPARE_OP_NOT_EQUAL,
			Value: locked,
		},
	}, []*etcdpb.Operation{
		{
			Op:      etcdpb.OperationType_OPERATION_TYPE_PUT,
			Key:     m.key,
			Value:   locked,
			LeaseId: leaseID,
		},
	}, nil)

	if err != nil {
		revokeLease()
		return fmt.Errorf("client: lock %q: txn failed: %w", m.key, err)
	}
	if !succeeded {
		revokeLease()
		return ErrLockAlreadyHeld
	}

	// 3. 抢锁成功，初始化本地状态。
	stopC := make(chan struct{})
	m.leaseID = leaseID
	m.stopC = stopC
	m.lostC = make(chan struct{})
	m.lost = false

	// 4. 注册到 Client，便于 Close 时统一释放。
	// 这里要在 Client 的锁内同时检查 closed：否则 Close 的 Range 可能
	// 在 Store 之前就已经跑完，这个锁就再也没人释放了。
	m.cli.mu.Lock()
	if m.cli.closed {
		m.cli.mu.Unlock()
		// Close 已经发生：回滚本地状态并撤销租约，不留下无人管理的锁。
		m.leaseID = 0
		m.stopC = nil
		m.lostC = nil
		revokeLease()
		return ErrClientClosed
	}
	// 注册到 Client 的 mutexMap，便于 Close 时统一释放。
	m.cli.mutexMap.Store(m.key, m)
	m.cli.mu.Unlock()

	// 5. 启动后台续租。
	// 关键：不能把调用方的 ctx 传给续租协程。业务方通常会在 Lock 返回后
	// 立刻 cancel 请求级 ctx（defer cancel()），那样续租协程会在第一次
	// select 时退出，锁在 TTL 到期后静默消失，而业务方毫不知情。
	// 续租的生命周期只由 Unlock（close(stopC)）或续租失败决定。
	go m.keepAliveLoop(leaseID, stopC, actualTTL)
	return nil
}

// keepAliveLoop 定期续租。leaseID 和 stopC 都以参数传入，避免和
// Unlock/重新 Lock 并发修改字段时产生数据竞争。
func (m *Mutex) keepAliveLoop(leaseID int64, stopC <-chan struct{}, ttl int64) {
	// ttl=1 时 ttl/2 == 0，time.NewTicker(0) 会直接 panic，因此至少 1 秒。
	interval := max(ttl/2, 1)
	ticker := time.NewTicker(time.Duration(interval) * time.Second)
	defer ticker.Stop()

	// 续租超时时间，和 ticker 的间隔一致
	renewTimeout := time.Duration(interval) * time.Second

	for {
		select {
		case <-stopC:
			// Unlock 或 Client.Close 已经主动停止续租。
			return
		case <-ticker.C:
			// 单次续租必须有超时：否则节点假死时会永远阻塞在这个协程里，
			// 停止信号也无法及时生效。
			ctx, cancel := context.WithTimeout(context.Background(), renewTimeout)
			err := m.cli.LeaseKeepAlive(ctx, leaseID)
			cancel() // 续租完成后立即取消 ctx，关闭底层 HTTP/2 流，避免流泄漏
			if err != nil {
				// 续租失败（包括租约已在服务端过期，LeaseKeepAlive 返回
				// ErrLeaseNotFound）。锁已经不可靠，必须显式标记并通知
				// Lost()，而不是静默退出让业务方误以为仍然持锁。
				m.markLost(leaseID)
				return
			}
		}
	}
}

// markLost 把锁标记为已丢失，并关闭 Lost() 返回的 channel。
// 如果 Unlock 已经先一步清理了状态（leaseID 变了），则不做任何事。
func (m *Mutex) markLost(leaseID int64) {
	m.mu.Lock()
	defer m.mu.Unlock()

	// m.leaseID != leaseID 表示 Unlock 已经清理了状态，不能再标记丢失
	// m.lost == true 表示已经标记过丢失，不能重复 close channel
	// stopC == nil 表示 Unlock 已经开始（或已经结束），此时不应该再向业务方
	// 报告"锁丢失"——业务方本来就在主动释放锁。
	if m.leaseID != leaseID || m.lost || m.stopC == nil {
		return
	}
	// 标记丢失并关闭 channel，通知业务方锁已经丢失。
	m.lost = true
	if m.lostC != nil {
		close(m.lostC)
	}
}

// Lost 返回一个 channel：当后台续租失败、锁已经丢失时该 channel 会被关闭。
// 未持锁时返回 nil（在 select 中永远阻塞）。
//
// 业务方在临界区里应当同时监听这个 channel，及时放弃已经失效的锁：
//
//	select {
//	case <-mu.Lost():
//	    // 锁已丢失，停止写入
//	}
func (m *Mutex) Lost() <-chan struct{} {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.lostC
}

// Unlock 释放锁：停止续租，再撤销租约（服务端会把绑定的 key 写成墓碑）。
func (m *Mutex) Unlock(ctx context.Context) error {
	m.mu.Lock()
	if m.leaseID == 0 {
		m.mu.Unlock()
		return ErrLockNotHeld
	}
	leaseID := m.leaseID

	// 先停止续租，避免撤销租约后后台协程又把它续上。
	// 置 nil 后即使并发调用 Unlock 也不会重复 close 同一个 channel。
	if m.stopC != nil {
		close(m.stopC)
		m.stopC = nil
	}
	m.mu.Unlock()

	// 撤销租约。服务端在 RevokeLease 时会为绑定到该租约的 key 写 Tombstone，
	// 从而原子地释放锁。这个操作本身是幂等的：租约已过期也不会报错。
	err := m.cli.LeaseRevoke(ctx, leaseID)

	// 状态清理放在 RPC 之后，但只清理"本次 Unlock 对应的租约"，
	// 避免两个并发 Unlock（或 Unlock 与重新 Lock）互相覆盖状态。
	m.mu.Lock()
	if m.leaseID == leaseID {
		m.leaseID = 0
		m.lost = false
		m.lostC = nil
	}
	m.mu.Unlock()

	// 只删除自己的注册：同一个 key 可能已经创建了新的 Mutex 实例，
	// 无条件 Delete 会把新实例从 Close 的释放列表里误删。
	m.cli.mutexMap.CompareAndDelete(m.key, m)

	if err != nil {
		return fmt.Errorf("client: unlock %q: revoke lease %d: %w", m.key, leaseID, err)
	}
	return nil
}
