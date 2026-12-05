package apply

// 完整状态机摘要。
//
// 为什么需要它：
//   - MVCC.StateDigest 只覆盖 MVCC 负责的数据（最新值、revision、租约、成员表）；
//   - 但 Applier 的幂等表同样影响后续 Apply 的结果：一个节点如果缺少某些
//     client request ID，遇到同一条重试日志时可能重复执行，与其他节点产生
//     状态机分歧；
//   - 所以“两个节点状态是否一致”必须把幂等表的 key 集合和 LRU 顺序也算进去。
//
// 但幂等表里缓存的结果（types.Result.Succeeded）不是跨节点必须一致的状态：
// Txn 在重启重放后可能被记为 Succeeded=false，即使第一次走的是成功分支
// （见 Apply 里对 txnResults 的注释）。把它纳入哈希只会制造假阳性，
// 因此这里只哈希 key 集合与顺序，不哈希缓存结果。

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"hash"

	"mini-etcd/internal/mvcc"
)

// stateDigestDomain 是组合哈希的域分隔前缀。
// 它保证“MVCC 摘要 + 幂等表摘要”的组合不会与任何单独一段哈希意外相等，
// 也为将来调整摘要格式留下版本位。
const stateDigestDomain = "mini-etcd/apply-state-digest/v1"

// StateDigest 是完整状态机的逻辑摘要。
//
// 它嵌入 mvcc.StateDigest，复用 revision / consistentIndex / keys / leases /
// members 等已有字段；额外增加幂等表相关的观测字段。
//
// 字段 Hash 有意覆盖（shadow）嵌入的 mvcc.StateDigest.Hash：
//   - 嵌入的 Hash 只覆盖 MVCC 部分，可通过 d.StateDigest.Hash 访问；
//   - 外层的 Hash 覆盖“MVCC + 幂等表 key 集合与 LRU 顺序”，
//     测试直接比较 d.Hash 就等于比较完整状态机。
//
// 类型只包含可比较字段（string / uint64 / int），测试可以直接用 == 比较。
type StateDigest struct {
	mvcc.StateDigest

	// Hash 覆盖 MVCC 状态 + 幂等表 key 集合与 LRU 顺序。
	Hash string `json:"hash"`

	// IdempotentHash 只覆盖有序的幂等表 key，便于失败时区分
	// “业务数据不一致”与“幂等表出现了分歧”。
	IdempotentHash string `json:"idempotent_hash"`

	// IdempotentKeys 是幂等表当前保存的 client request ID 数量。
	IdempotentKeys int `json:"idempotent_keys"`
}

// StateDigest 计算完整状态机摘要。
//
// 幂等表的读取使用 lru.Cache.Keys()：它内部加锁，并按“从旧到新”返回 key，
// 不会改变 LRU 顺序；所有节点按相同的日志顺序更新这张表，因此顺序本身
// 也是确定性的、可以跨节点比较的状态。
//
// 注意：摘要读取 MVCC 和幂等表是两个独立快照，不保证严格同一时刻。
// 它用于 quiesce 之后的稳定状态比较；稳态下没有并发 Apply，
// 两次读取看到的是同一个日志位置。
func (a *Applier) StateDigest() (StateDigest, error) {
	base, err := a.mvccStorage.StateDigest()
	if err != nil {
		return StateDigest{}, err
	}

	// 幂等表 key 的哈希：长度前缀 + key，保留顺序，避免
	// ("ab","c") 与 ("a","bc") 这类拼接碰撞。
	keys := a.idempotent.Keys()
	idempotentHash := sha256.New()
	for _, key := range keys {
		writeDigestBytes(idempotentHash, []byte(key))
	}
	idempotentSum := hex.EncodeToString(idempotentHash.Sum(nil))

	// 组合哈希：先写域分隔符，再写 MVCC 摘要（它本身已经是确定性的十六进制
	// 字符串），最后写幂等表摘要。这样任意一部分变化都会改变最终 Hash。
	combined := sha256.New()
	combined.Write([]byte(stateDigestDomain))
	writeDigestBytes(combined, []byte(base.Hash))
	writeDigestBytes(combined, []byte(idempotentSum))

	return StateDigest{
		StateDigest:    base,
		Hash:           hex.EncodeToString(combined.Sum(nil)),
		IdempotentHash: idempotentSum,
		IdempotentKeys: len(keys),
	}, nil
}

// writeDigestBytes 先写 8 字节大端长度，再写内容。
// 与 mvcc 包的 digestBytes 保持相同编码，方便两段摘要独立演进。
func writeDigestBytes(h hash.Hash, b []byte) {
	var buf [8]byte
	binary.BigEndian.PutUint64(buf[:], uint64(len(b)))
	h.Write(buf[:])
	h.Write(b)
}
