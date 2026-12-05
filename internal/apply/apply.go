package apply

import (
	"bytes"
	"encoding/gob"
	"errors"
	"fmt"
	"log"
	"mini-etcd/internal/config"
	"mini-etcd/internal/mvcc"
	"mini-etcd/internal/types"
	"sync"

	lru "github.com/hashicorp/golang-lru/v2"
	"go.etcd.io/etcd/raft/v3/raftpb"
)

// idempotentCacheSize 是幂等表最多保留的客户端请求 ID 数量。
// 超出后按 LRU 淘汰：淘汰顺序只由 Apply 的日志顺序决定，所有节点一致。
const idempotentCacheSize = 10000

type WatchNotifier interface {
	NotifyWatcher(key string, event mvcc.Event)
}

// idempotentEntry 是幂等表里的一条记录。
//
// result 在首次出现该请求的日志所属批次提交成功后才写入；在此之前 ready=false。
// 用指针而不是直接存 Result，是为了在批次提交后原地更新结果而不触碰 LRU 的
// 顺序：LRU 的淘汰顺序必须只由日志顺序决定，否则不同节点的批次边界不同，
// 会淘汰出不同的 key，导致某些节点跳过重复日志、另一些节点重复执行。
type idempotentEntry struct {
	result types.Result // 该请求的执行结果
	ready  bool         // ready=false 表示该请求的日志还没提交成功，result 还不能用
}

// Applier 定义了应用已提交日志条目的接口
type Applier struct {
	mvccStorage *mvcc.MVCC    // 状态机的持久化存储
	waiters     sync.Map      // 用于等待日志应用完成的同步机制，key 是 requestID，value 是 chan error
	notifier    WatchNotifier // 用于通知 Server 层的 Hub，触发 watch channel 的事件分发

	// idempotent 是客户端请求 ID -> 上次执行结果的幂等表。
	//
	// 为什么必须放在 Apply 而不是 Leader 的 gRPC handler 里：
	//   - 写请求可能被客户端重试到另一个节点，甚至重试时集群已经换了 Leader，
	//     存在每个进程里的缓存会漏掉，导致 Txn 被重复执行；
	//   - Apply 的输入是已提交的 Raft 日志，所有节点按同样顺序更新这张表，
	//     因此"是否跳过这条日志"的判定在所有节点上一致，不会产生状态机分歧。
	//
	// 幂等表本身也会随 Applier 快照一起复制（见 GetSnapshot/ApplySnapshot）：
	// 只靠快照追赶、或重启后重放日志的节点，如果缺少快照之前的请求 ID，
	// 遇到同一条重试日志时可能重复执行，与其他节点产生状态机分歧。
	// 窗口仍然是有限的（LRU 上限 idempotentCacheSize 条）。
	idempotent *lru.Cache[string, *idempotentEntry]
}

func NewApplier(mvccStorage *mvcc.MVCC) *Applier {
	// 创建一个 LRU 缓存用于存储幂等表，此方法在 main 里先于 RestoreIdempotentFromSnapshot 调用
	// 保证了幂等表在快照恢复之前就已经初始化，避免 RestoreIdempotentFromSnapshot 里访问空指针
	idempotent, err := lru.New[string, *idempotentEntry](idempotentCacheSize)
	if err != nil {
		// 容量是编译期常量，只有 <= 0 才会失败，属于编程错误。
		panic(fmt.Sprintf("apply: create idempotent cache: %v", err))
	}
	return &Applier{
		mvccStorage: mvccStorage,
		idempotent:  idempotent,
	}
}

// SetNotifier 设置通知器
func (a *Applier) SetNotifier(notifier WatchNotifier) {
	a.notifier = notifier
}

// notifyWaiter 唤醒等待该请求的客户端（如果客户端还没超时离开）
func (a *Applier) notifyWaiter(requestID string, res types.Result) {
	if requestID == "" {
		return
	}
	// LoadAndDelete 是原子操作，避免和 RemoveWaiter 竞争时重复通知
	if ch, ok := a.waiters.LoadAndDelete(requestID); ok {
		ch.(chan types.Result) <- res // channel 带 1 个缓冲，不会阻塞
	}
}

// RegisterWaiter 注册等待者并返回 channel，供 Server 调用
func (a *Applier) RegisterWaiter(requestID string) chan types.Result {
	ch := make(chan types.Result, 1)
	a.waiters.Store(requestID, ch)
	return ch
}

// RemoveWaiter 清理超时的等待者，防止内存泄漏
func (a *Applier) RemoveWaiter(requestID string) {
	a.waiters.Delete(requestID)
}

// Apply 应用已提交的日志条目到状态机。
//
// 本批所有可应用的日志会合并进同一个 bbolt 事务（见 MVCC.ApplyBatch），
// 一批日志只落盘一次，而不是每条日志一次 fsync。
// 副作用是通知客户端必须推迟到整批提交成功之后：否则提交失败时客户端已经收到了成功。
func (a *Applier) Apply(entries []raftpb.Entry) error {
	if len(entries) == 0 {
		return nil
	}

	var (
		batch            []mvcc.Entry              // 本批待应用的日志
		indexToRequestID = make(map[uint64]string) // 本批日志索引 -> requestID，提交成功/失败后据此通知客户端

		// duplicateOf 记录本批内"与前面某条日志拥有相同客户端请求 ID"的日志：
		// key 是重复日志的索引，value 是本批中第一次出现的日志索引。
		// 重复日志不进入状态机，但它的等待者仍要收到第一次执行的结果。
		duplicateOf = make(map[uint64]uint64)

		// pendingEntries 记录本批首次出现、结果尚未确定的幂等条目。
		// key 是日志索引，value 是已经放进幂等表的占位对象；整批提交成功后
		// 再把真实结果填进去。
		pendingEntries = make(map[uint64]*idempotentEntry)

		// pendingClientIDs 记录这些占位条目对应的幂等表 key，
		// 用于把同批内后续的重复日志指向第一次出现的位置。
		pendingClientIDs = make(map[string]uint64) // "OP:clientID" -> 首次出现的日志索引
	)

	// flushBatch 把当前累积的 KV 日志合并成一批提交，并在整批落盘成功后才通知
	// 客户端与 Watch 监听器。租约命令会直接修改状态机，所以它到来之前必须先
	// 把前面的 KV 日志刷出去，保证日志的先后顺序。
	flushBatch := func() error {
		if len(batch) == 0 {
			return nil
		}
		events, txnResults, err := a.mvccStorage.ApplyBatch(batch)
		if err != nil {
			// 整批已经回滚，这一批里的客户端一个都不能收到成功。
			// 幂等表也不能更新：失败后客户端重试必须能重新执行。
			for _, reqID := range indexToRequestID {
				a.notifyWaiter(reqID, types.Result{Err: err})
			}
			log.Printf("[apply] 应用日志失败, 索引: %d-%d, 错误: %v\n", batch[0].Index, batch[len(batch)-1].Index, err)
			// 提交失败时这些占位条目没有"执行过"，必须从幂等表移除，
			// 否则之后的重试会被误判为已经处理过而直接跳过。
			// Apply 返回错误会导致本节点退出，但把状态清理干净仍然是必要的。
			for key := range pendingClientIDs {
				a.idempotent.Remove(key)
			}
			batch = nil
			indexToRequestID = make(map[uint64]string)
			duplicateOf = make(map[uint64]uint64)
			pendingEntries = make(map[uint64]*idempotentEntry)
			pendingClientIDs = make(map[string]uint64)
			return err
		}

		// 整批落盘成功之后先填充占位条目的结果，再通知客户端。
		// 注意这里只修改对象字段，不调用 idempotent.Add：LRU 的顺序变化
		// 必须只由日志顺序决定，不能受"这一批包含多少条日志"影响。
		//
		// 重启重放时，MVCC 会按 appliedIndex <= consistentIndex 跳过已经应用过的
		// 条目，applyTxn 对这类条目返回 false。这里会把它们记成 Succeeded=false：
		// 跳过与否的决策仍与其他节点一致（状态机不会分歧），只是本节点之后对同一
		// Txn 的重复请求会返回 false。要彻底修正需要把 Txn 的结果一起持久化。
		for idx, e := range pendingEntries {
			e.result = types.Result{Succeeded: txnResults[idx]}
			e.ready = true
		}

		// 通知客户端。txnResults 记录每条日志实际执行的分支：
		// TXN 命中所有 compares 时为 true（分布式锁靠它判断是否抢到锁），
		// 走 failure 分支时为 false；PUT/DELETE 恒为 false。
		for idx, reqID := range indexToRequestID {
			// 批内重复的日志没有真正执行，它的结果是第一次出现的那条日志的结果。
			// 先拿到当前日志的索引 idx，查 duplicateOf 得到第一次出现的索引 canonical，再用 canonical 去 txnResults 里取结果。
			// 如果 idx 不是重复日志，duplicateOf[idx] 不存在，canonical 就是 idx 本身。
			canonical := idx
			if first, ok := duplicateOf[idx]; ok {
				canonical = first
			}
			a.notifyWaiter(reqID, types.Result{Succeeded: txnResults[canonical]})
		}

		// 成功应用一批日志后，通知所有 watch channel
		for _, event := range events {
			if a.notifier != nil {
				a.notifier.NotifyWatcher(event.Key, event)
			}
		}
		log.Printf("[apply] 已应用 %d 条日志, 索引: %d-%d\n", len(batch), batch[0].Index, batch[len(batch)-1].Index)

		batch = nil
		// 这些映射只属于这一批：下一次 flush 是另一批日志，
		// 残留旧条目会让已经通知过的请求被重复处理。
		indexToRequestID = make(map[uint64]string)
		duplicateOf = make(map[uint64]uint64)
		pendingEntries = make(map[uint64]*idempotentEntry)
		pendingClientIDs = make(map[string]uint64)
		return nil
	}

	// dedupClientRequest 在日志进入状态机之前做幂等检查。
	// 返回 true 表示这条日志不能再执行：
	//   - 幂等表命中：之前已经执行过，直接把上次的结果返回给等待者；
	//   - 本批内重复：第一次出现的那条日志还没提交，记录别名，等 flush 时一起通知。
	dedupClientRequest := func(op, clientID string, index uint64, requestID string) bool {
		if clientID == "" {
			// HTTP 等入口没有客户端请求 ID，保持原有语义：不去重。
			return false
		}
		// key 带上操作类型，避免不同操作复用同一个 ID 时互相串结果。
		key := op + ":" + clientID

		if cached, ok := a.idempotent.Get(key); ok {
			if cached.ready {
				// 之前已经提交过，直接返回上次的结果。
				a.notifyWaiter(requestID, cached.result)
			} else {
				// 第一次出现的日志在当前批次里还没提交，记录别名，
				// 等 flush 时用第一次的结果通知它。
				first, ok := pendingClientIDs[key]
				if !ok {
					// 防御：not-ready 的条目理论上一定属于当前批次。
					// 万一状态异常，也宁可按"已处理"跳过，不能重复执行。
					log.Printf("[apply] 幂等条目未就绪且不在当前批次, key=%q, 索引: %d\n", key, index)
					a.notifyWaiter(requestID, types.Result{})
					return true
				}
				indexToRequestID[index] = requestID
				duplicateOf[index] = first
			}
			return true
		}

		// 占位条目可能因为本批写入过多而被 LRU 淘汰，但同一批里的重复日志
		// 仍然不能执行第二次，必须用 pendingClientIDs 兜底。
		if first, ok := pendingClientIDs[key]; ok {
			indexToRequestID[index] = requestID
			duplicateOf[index] = first
			return true
		}

		// 首次出现：先占位，再让日志进入状态机。
		// 占位必须在进入 batch 之前完成，这样同一批里后面的重复日志一定能
		// 看到这个 key；占位与否只由日志顺序决定，与批次边界无关。
		e := &idempotentEntry{}
		a.idempotent.Add(key, e)
		pendingEntries[index] = e
		pendingClientIDs[key] = index
		return false
	}

	for _, entry := range entries {
		// 先解析命令信封（request_id + op），再在 switch 里调用各自具体的 Decode：
		// PUT/DELETE 与 TXN 的命令结构不同，不能用同一个 Decode 解析。
		cmdType, ok := types.DecodeCommandType(entry.Data)
		if !ok {
			log.Printf("[apply] 无法解析的日志索引: %d, 数据: %q\n", entry.Index, string(entry.Data))
			continue
		}

		switch cmdType.Op {
		case "PUT": // 处理 PUT 命令
			cmd, ok := types.DecodeCommand(entry.Data)
			if !ok {
				log.Printf("[apply] 无法解析的 PUT 命令, 索引: %d, 数据: %q\n", entry.Index, string(entry.Data))
				a.notifyWaiter(cmdType.RequestID, types.Result{Err: fmt.Errorf("无法解析的 PUT 命令")})
				continue
			}
			if dedupClientRequest("PUT", cmd.ClientRequestID, entry.Index, cmd.RequestID) {
				continue
			}
			batch = append(batch, mvcc.Entry{Index: entry.Index, Op: "PUT", Key: cmd.Key, Value: cmd.Value, LeaseID: cmd.LeaseID})
			indexToRequestID[entry.Index] = cmd.RequestID
		case "DELETE": // 处理 DELETE 命令
			cmd, ok := types.DecodeCommand(entry.Data)
			if !ok {
				log.Printf("[apply] 无法解析的 DELETE 命令, 索引: %d, 数据: %q\n", entry.Index, string(entry.Data))
				a.notifyWaiter(cmdType.RequestID, types.Result{Err: fmt.Errorf("无法解析的 DELETE 命令")})
				continue
			}
			if dedupClientRequest("DELETE", cmd.ClientRequestID, entry.Index, cmd.RequestID) {
				continue
			}
			batch = append(batch, mvcc.Entry{Index: entry.Index, Op: "DELETE", Key: cmd.Key, LeaseID: cmd.LeaseID})
			indexToRequestID[entry.Index] = cmd.RequestID
		case "TXN": // 处理事务命令
			txnCmd, err := types.DecodeTxnCommand(entry.Data)
			if err != nil {
				// 命令已经进了日志，无法回滚；至少要唤醒等待者，避免客户端干等到超时。
				// 与未知命令一致：跳过这条日志，后续写入会推进 consistentIndex。
				// 注意必须用信封里的 RequestID：解析失败时 txnCmd 是零值，RequestID 为空，
				// notifyWaiter 会直接返回，客户端只能等到 5 秒超时。
				log.Printf("[apply] 解析事务命令失败, 索引: %d, request ID: %s, 错误: %v\n", entry.Index, cmdType.RequestID, err)
				a.notifyWaiter(cmdType.RequestID, types.Result{Err: fmt.Errorf("解析事务命令失败: %w", err)})
				continue
			}
			// 在进入批次之前校验：非法事务只跳过这一条，而不是让整批回滚。
			// 校验结果是确定性的，所有节点都会跳过同一条日志，不会造成状态机分歧；
			// 正常路径下 Server 已经校验过，这里是对损坏日志的防御。
			if err := types.ValidateTxnCommand(txnCmd); err != nil {
				log.Printf("[apply] 非法事务, 索引: %d, request ID: %s, 错误: %v\n", entry.Index, txnCmd.RequestID, err)
				a.notifyWaiter(txnCmd.RequestID, types.Result{Err: err})
				continue
			}
			if dedupClientRequest("TXN", txnCmd.ClientRequestID, entry.Index, txnCmd.RequestID) {
				continue
			}
			batch = append(batch, mvcc.Entry{Index: entry.Index, Op: "TXN", Txn: txnCmd})
			indexToRequestID[entry.Index] = txnCmd.RequestID
		// 处理租约命令
		case types.OpLeaseGrant, types.OpLeaseRevoke, types.OpLeaseKeepAlive:
			// 租约命令立即修改状态机，而 PUT/DELETE/TXN 是攒成一批最后统一提交的。
			// 这里必须先刷出已累积的 KV 日志，否则同一批 Ready 里的
			// [PUT k lease=1, LEASE_REVOKE 1] 会先执行 Revoke 再执行 Put，
			// 结果 key 绑定到一个已经不存在的租约上，永远不会被回收。
			if err := flushBatch(); err != nil {
				return err
			}

			var leaseCmd types.LeaseCommand
			leaseCmd, err := types.DecodeLeaseCommand(entry.Data)
			if err != nil {
				log.Printf("[apply] 解析租约命令失败, 索引: %d, 错误: %v\n", entry.Index, err)
				a.notifyWaiter(cmdType.RequestID, types.Result{Err: fmt.Errorf("解析租约命令失败: %w", err)})
				continue
			}
			// 语义校验放在应用之前：结果是确定性的（所有节点看同一条日志），
			// 非法命令只跳过这一条，而不是让状态机写出错误的过期时间。
			if err := types.ValidateLeaseCommand(leaseCmd); err != nil {
				log.Printf("[apply] 非法租约命令, 索引: %d, request ID: %s, 错误: %v\n", entry.Index, leaseCmd.RequestID, err)
				a.notifyWaiter(leaseCmd.RequestID, types.Result{Err: err})
				continue
			}

			switch leaseCmd.Op {
			case types.OpLeaseGrant:
				err := a.mvccStorage.GrantLease(leaseCmd.LeaseID, leaseCmd.TTL, leaseCmd.LeaseStart, entry.Index)
				a.notifyWaiter(leaseCmd.RequestID, types.Result{Err: err})
				if err != nil {
					// Grant 失败直接返回，后续的日志也不应用了。因为 LeaseID 是全局唯一的，如果 Grant 失败，
					// 后续的日志里可能有绑定这个 LeaseID 的 PUT/DELETE，应用这些日志会导致状态机分歧。
					return err
				}
				// 租约命令各自开启独立事务并立即拿到结果，已经在上面的 notifyWaiter 通知过了，
				// 不需要再进入 indexToRequestID 等待批次提交。

			case types.OpLeaseRevoke:
				eventsLease, err := a.mvccStorage.RevokeLease(leaseCmd.LeaseID, entry.Index)
				a.notifyWaiter(leaseCmd.RequestID, types.Result{Err: err})
				if err != nil {
					// Revoke 失败也直接返回
					return err
				}

				// 租约过期会删除绑定的 Key，需要把这些 DELETE 事件推给 Watch
				if a.notifier != nil {
					for _, ev := range eventsLease {
						a.notifier.NotifyWatcher(ev.Key, ev)
					}
				}
			case types.OpLeaseKeepAlive:
				err := a.mvccStorage.KeepAliveLease(leaseCmd.LeaseID, leaseCmd.LeaseStart, entry.Index)
				a.notifyWaiter(leaseCmd.RequestID, types.Result{Err: err})
				// 租约不存在是正常的客户端错误（已过期/已撤销），只返回给客户端。
				// 不能把整个 Apply 判为失败：Raft 循环会在 Apply 返回错误时
				// log.Fatalf 退出进程，一个过期的 keepalive 就能打挂整个节点。
				if err != nil && !errors.Is(err, mvcc.ErrLeaseNotFound) {
					return err
				}
			}
		default:
			// 未知命令也要唤醒客户端，否则客户端只能等到 5 秒超时
			err := fmt.Errorf("unknown command: %s", cmdType.Op)
			a.notifyWaiter(cmdType.RequestID, types.Result{Err: err})
			log.Printf("[apply] 未知命令: %s, request ID: %s\n", cmdType.Op, cmdType.RequestID)
		}
	}

	// 批量提交剩余的 KV 日志
	return flushBatch()
}

// GetConsistentIndex 获取当前已应用的最高日志索引
func (a *Applier) GetConsistentIndex() (uint64, error) {
	return a.mvccStorage.GetConsistentIndex()
}

// AdvanceConsistentIndex 把状态机的已应用索引推进到 index。
// 空日志和配置变更没有业务数据，但必须计入索引，否则快照索引会超过状态机索引，
// 重启时 raft 的 appliedTo 会 panic（详见 MVCC.AdvanceConsistentIndex）。
func (a *Applier) AdvanceConsistentIndex(index uint64) error {
	return a.mvccStorage.AdvanceConsistentIndex(index)
}

// UpsertMember 把成员地址写入状态机。
// 成员表放在状态机里是为了随快照一起复制：ConfState 只有节点 ID，
// 落后节点只靠快照追赶时无法从快照元数据里恢复 Raft/gRPC 地址。
func (a *Applier) UpsertMember(id uint64, raftAddr, grpcAddr string) (config.Member, error) {
	return a.mvccStorage.UpsertMember(id, raftAddr, grpcAddr)
}

// RemoveMember 从状态机中删除成员。
func (a *Applier) RemoveMember(id uint64) error {
	return a.mvccStorage.RemoveMember(id)
}

// GetMembers 读取状态机中的全量成员表（快照恢复后用它重建地址表）。
func (a *Applier) GetMembers() (map[uint64]config.Member, error) {
	return a.mvccStorage.GetMembers()
}

// Applier 层快照的包装格式。
//
// MVCC 的快照只包含 KV/租约/成员等业务状态，但幂等表同样影响后续 Apply 的
// 结果：一个节点如果只靠快照追赶，会缺少快照之前的客户端请求 ID，遇到同一条
// 重试日志时可能重复执行，与其他节点产生状态机分歧。因此这里在 MVCC 快照
// 外面再包一层，把幂等表一起复制。
//
// 内层仍然是 MVCC 自己的 MVC2 格式，不改变 MVCC 的职责。
var applierSnapshotMagic = []byte("APL1")

type applierSnapshot struct {
	MVCC       []byte
	Idempotent []idempotentSnapshotEntry
}

type idempotentSnapshotEntry struct {
	Key       string // "OP:clientID"
	Succeeded bool   // 事务是否走了 success 分支；Put/Delete 恒为 false
}

// decodeApplierSnapshot 解析 Applier 快照。
// wrapped=false 表示这是本次改动之前的旧快照，只有 MVCC 数据，没有幂等表。
func decodeApplierSnapshot(data []byte) (env applierSnapshot, wrapped bool, err error) {
	if !bytes.HasPrefix(data, applierSnapshotMagic) {
		return applierSnapshot{MVCC: data}, false, nil
	}
	if err := gob.NewDecoder(bytes.NewReader(data[len(applierSnapshotMagic):])).Decode(&env); err != nil {
		return applierSnapshot{}, false, fmt.Errorf("apply: decode snapshot: %w", err)
	}
	return env, true, nil
}

// ApplySnapshot 用快照替换状态机（MVCC 数据 + 幂等表）。
func (a *Applier) ApplySnapshot(snapshot raftpb.Snapshot) error {
	env, _, err := decodeApplierSnapshot(snapshot.Data)
	if err != nil {
		return err
	}
	if err := a.mvccStorage.ApplySnapshot(env.MVCC); err != nil {
		return err
	}
	// 幂等表必须和状态机一起切换：先清空本地旧表（它可能包含快照索引之后
	// 尚未提交的记录），再按快照里的顺序恢复。
	a.restoreIdempotent(env.Idempotent)
	return nil
}

// RestoreIdempotentFromSnapshot 只恢复幂等表，不触碰 MVCC 状态。
//
// 重启时 bbolt 可能比磁盘快照新，main 会跳过 ApplySnapshot，但幂等表不在 bbolt
// 里，只能从快照恢复。否则 raft 从快照索引开始重放日志时，会缺少快照之前的
// 客户端请求 ID，遇到重复日志时与其他节点做出不同决策。
func (a *Applier) RestoreIdempotentFromSnapshot(data []byte) error {
	env, wrapped, err := decodeApplierSnapshot(data)
	if err != nil {
		return err
	}
	if !wrapped {
		// 旧格式快照没有幂等表，保持当前的表（启动时为空）不变。
		return nil
	}
	a.restoreIdempotent(env.Idempotent)
	return nil
}

// restoreIdempotent 用快照内容替换幂等表。
// 快照按从旧到新的顺序记录，依次 Add 即可还原 LRU 的相对顺序。
func (a *Applier) restoreIdempotent(entries []idempotentSnapshotEntry) {
	a.idempotent.Purge() // 清空当前的幂等表
	for _, e := range entries {
		// 只要快照里有记录，就说明它已经提交过，ready=true。
		a.idempotent.Add(e.Key, &idempotentEntry{
			result: types.Result{Succeeded: e.Succeeded},
			ready:  true,
		})
	}
}

// GetSnapshot 获取状态机的快照数据（MVCC 状态 + 幂等表）。
func (a *Applier) GetSnapshot() ([]byte, error) {
	mvccData, err := a.mvccStorage.GetSnapshot()
	if err != nil {
		return nil, err
	}

	// Keys() 返回从旧到新的顺序；快照恢复时按同样的顺序 Add 即可还原
	// LRU 的相对顺序，保证各节点后续的淘汰结果一致。
	keys := a.idempotent.Keys()
	entries := make([]idempotentSnapshotEntry, 0, len(keys))
	for _, key := range keys {
		// Peek 不会提升 recency，避免生成快照这个只读操作改变淘汰顺序。
		e, ok := a.idempotent.Peek(key)
		if !ok || !e.ready {
			continue
		}
		entries = append(entries, idempotentSnapshotEntry{
			Key:       key,
			Succeeded: e.result.Succeeded,
		})
	}

	var buf bytes.Buffer
	buf.Write(applierSnapshotMagic)
	if err := gob.NewEncoder(&buf).Encode(applierSnapshot{
		MVCC:       mvccData,
		Idempotent: entries,
	}); err != nil {
		return nil, fmt.Errorf("apply: encode snapshot: %w", err)
	}
	return buf.Bytes(), nil
}

// StateDigest 返回 MVCC 状态机的逻辑状态摘要，供故障注入测试在 quiesce 后
// 比较各节点是否收敛（S-01/S-03/C-05）。
//
// 摘要不包含 Applier 的幂等表：它是去重缓存，不属于 MVCC 状态机；
// 完整版（含幂等表 key 集合与 LRU 顺序）见 docs/todo.md 的 P1-6。
func (a *Applier) StateDigest() (mvcc.StateDigest, error) {
	return a.mvccStorage.StateDigest()
}

// Get 获取状态机中指定 key 的值，第二个返回值表示 key 是否存在
func (a *Applier) Get(key string) (string, bool) {
	val, err := a.mvccStorage.Get(key)
	if err != nil {
		// key 不存在是正常情况，不当作错误打印
		if !errors.Is(err, mvcc.ErrKeyNotFound) {
			log.Printf("Error getting key %s: %v", key, err)
		}
		return "", false
	}
	return val, true
}

// GetExpiredLeases 扫描状态机里过期的 LeaseID
func (a *Applier) GetExpiredLeases() ([]int64, error) {
	return a.mvccStorage.GetExpiredLeases()
}

// ForceSync 强制同步状态机到磁盘，确保快照数据落盘后再清理 WAL。
func (a *Applier) ForceSync() error {
	return a.mvccStorage.ForceSync()
}
