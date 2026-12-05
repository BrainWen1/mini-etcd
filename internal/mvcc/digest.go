package mvcc

// StateDigest：状态机逻辑状态的确定性摘要。
//
// 用途：故障注入测试在 quiesce（停写 → 等 appliedIndex 追平并稳定）之后，
// 比较各节点的摘要，验证“相同日志前缀 ⇒ 相同状态机状态”（S-01/S-03/C-05）。
//
// 两条设计约束：
//   1. 只哈希逻辑状态，不哈希 gob 字节。Go 的 map 遍历顺序不保证稳定，
//      快照字节相同不代表状态相同，反之亦然。
//   2. 不包含历史版本和可重建索引。MVCC 的后台 GC 按本节点时钟删除旧版本，
//      不同节点的历史版本集合可能不同；DataRevision / LeaseKeyRev 是派生索引，
//      已由 Data 与 LeaseKey 决定。把这两类数据放进摘要会制造假阳性。

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"hash"
	"mini-etcd/internal/backend"
	"mini-etcd/internal/config"
	"sort"
	"strings"
)

// StateDigest 是 MVCC 状态机逻辑状态的摘要。
//
// Hash 覆盖：全局 revision、consistentIndex、每个 key 的最新值（包含墓碑）、
// 租约（TTL + 过期时间）、租约绑定的 key 集合、成员表。
// Applier 层的完整摘要还会叠加幂等表的 key 集合与 LRU 顺序。
//
// 其余字段是便于测试失败时定位问题的计数，不参与比较。
// JSON tag 使用 mvcc_ 前缀：apply.StateDigest 会把本结构嵌入并额外提供
// 组合摘要 Hash。如果这里也叫 "hash"，status.json 里会出现两个含义不同的
// "Hash"/"hash" 字段，排障时容易误读。
type StateDigest struct {
	Hash            string `json:"mvcc_hash"` // SHA-256，小写十六进制
	Revision        uint64 `json:"revision"`
	ConsistentIndex uint64 `json:"consistent_index"`
	Keys            int    `json:"keys"` // 最新值仍存在的 key 数量（不含墓碑）
	Leases          int    `json:"leases"`
	Members         int    `json:"members"`
}

// StateDigest 计算当前状态机的逻辑状态摘要。
//
// 摘要按 bbolt 游标顺序（key 的字节序）遍历，所有节点对同一组 key 的顺序一致；
// 租约绑定的 key 列表在哈希前显式排序，避免 JSON 数组顺序影响结果。
//
// 注意：幂等表（Applier.idempotent）不在本摘要内。它是服务端去重缓存，
// 不属于 MVCC 状态机；完整状态机摘要由 apply.StateDigest 在本摘要之上
// 叠加幂等表的 key 集合与 LRU 顺序（见 internal/apply/digest.go）。
func (m *MVCC) StateDigest() (StateDigest, error) {
	var out StateDigest
	h := sha256.New()

	err := m.be.View(func(tx backend.ReadTx) error {
		out.Revision = readMetaUint64(tx, backend.RevisionKey)
		out.ConsistentIndex = readMetaUint64(tx, backend.ConsistentIndexKey)
		digestUint64(h, out.Revision)
		digestUint64(h, out.ConsistentIndex)

		// 每个 key 的最新版本。墓碑也要参与哈希：删除过的 key（有墓碑记录）
		// 和从未存在过的 key 是两种不同的状态。
		if c := tx.GetCursor(backend.DataRevisionBucket); c != nil {
			for k, v := c.First(); k != nil; k, v = c.Next() {
				digestBytes(h, k)
				if len(v) != 8 {
					// 损坏记录不能静默跳过，否则两个状态确实不同的节点可能算出同一摘要。
					h.Write([]byte{0})
					digestBytes(h, v)
					continue
				}
				rev := binary.BigEndian.Uint64(v)
				digestUint64(h, rev)
				val := tx.Get(backend.DataBucket, backend.GetKeyWithRevision(string(k), rev))
				if bytes.Equal(val, TombstoneValue) {
					h.Write([]byte{1}) // 已删除
					continue
				}
				h.Write([]byte{2}) // 仍存在
				digestBytes(h, val)
				out.Keys++
			}
		}

		// 租约：value 是 [TTL(8) + ExpireTime(8)]，由日志里的 leaseStart + TTL
		// 决定，不含本地时钟，因此可以跨节点比较。
		if c := tx.GetCursor(backend.LeaseBucket); c != nil {
			for k, v := c.First(); k != nil; k, v = c.Next() {
				digestBytes(h, k)
				digestBytes(h, v)
				out.Leases++
			}
		}

		// 租约绑定：value 是 JSON []string。数组顺序理论上由日志顺序决定，
		// 但摘要只关心集合，排序后再哈希。
		if c := tx.GetCursor(backend.LeaseKeyBucket); c != nil {
			for k, v := c.First(); k != nil; k, v = c.Next() {
				digestBytes(h, k)
				var keys []string
				if err := json.Unmarshal(v, &keys); err != nil {
					digestBytes(h, v)
					continue
				}
				sort.Strings(keys)
				for _, key := range keys {
					digestBytes(h, []byte(key))
				}
			}
		}

		// 成员表存放在 MetaBucket 的 "member/<id>" 键下。
		// 游标顺序对所有节点一致；成员记录本身用 ID/两个地址做规范化编码。
		if c := tx.GetCursor(backend.MetaBucket); c != nil {
			for k, v := c.First(); k != nil; k, v = c.Next() {
				if !strings.HasPrefix(string(k), MembershipMetaPrefix) {
					continue
				}
				digestBytes(h, k)
				var member config.Member
				if err := json.Unmarshal(v, &member); err != nil {
					digestBytes(h, v)
					continue
				}
				digestUint64(h, member.ID)
				digestBytes(h, []byte(member.RaftAddr))
				digestBytes(h, []byte(member.GRPCAddr))
				out.Members++
			}
		}

		return nil
	})
	if err != nil {
		return StateDigest{}, fmt.Errorf("mvcc: 计算状态摘要失败: %w", err)
	}

	out.Hash = hex.EncodeToString(h.Sum(nil))
	return out, nil
}

// readMetaUint64 读取 MetaBucket 中的一个 uint64 元数据；缺失或长度异常时按 0 处理。
func readMetaUint64(tx backend.ReadTx, key string) uint64 {
	if b := tx.Get(backend.MetaBucket, []byte(key)); len(b) == 8 {
		return binary.BigEndian.Uint64(b)
	}
	return 0
}

// digestUint64 以大端序写入固定长度整数，保证不同平台结果一致。
func digestUint64(h hash.Hash, v uint64) {
	var buf [8]byte
	binary.BigEndian.PutUint64(buf[:], v)
	h.Write(buf[:])
}

// digestBytes 先写 8 字节长度再写内容，避免 ("ab","c") 与 ("a","bc") 碰撞。
func digestBytes(h hash.Hash, b []byte) {
	digestUint64(h, uint64(len(b)))
	h.Write(b)
}
