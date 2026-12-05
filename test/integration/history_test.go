package integration

// 客户端历史与 Porcupine 线性一致性检查的公共设施。
//
// 这套设施解决三个问题：
//
//  1. 历史怎么记：每个逻辑操作生成一个稳定的客户端请求 ID；一次逻辑操作
//     内部的多次重试复用同一个 ID（状态机据此做幂等去重），但每次尝试使用
//     不同的内部 RequestID（只用于本地 waiter 配对）。所有逻辑操作都写入
//     history.jsonl；其中“客户端收到成功响应”的操作再写一份
//     porcupine-history.jsonl，作为线性一致性检查的输入。
//
//  2. 未知结果怎么处理：写请求超时时，客户端无法区分“还没提交”和
//     “已经提交但响应丢了”。这类操作记为 unknown，不进入成功历史。这不是
//     在“洗掉”违例：unknown 操作本身没有可观测的返回值，Porcupine 的
//     成功历史只包含客户端确实收到了响应的操作。如果之后用同一个客户端
//     请求 ID 重试并成功，这次逻辑操作会以第一次调用的开始时间、重试成功的
//     返回时间进入历史——线性化点仍然落在这个闭区间内。
//
//  3. 模型怎么写：KV 模型按 key 分区。不同 key 的操作互不影响，分区后
//     每个 partition 是一次单寄存器检查，既降低 Porcupine 的搜索空间，也让
//     失败时更容易定位到具体 key。put 总是可执行；get 的返回值必须等于
//     当前状态。空字符串表示 key 不存在（与 client.Get 的语义一致）。

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"mini-etcd/internal/mvcc"

	"github.com/anishathalye/porcupine"
)

const (
	// 两个 JSONL 文件的固定文件名，失败现场里可以直接用 jq 分析。
	historyFilePath          = "history.jsonl"
	porcupineHistoryFilePath = "porcupine-history.jsonl"

	historyOpPut = "put"
	historyOpGet = "get"
)

// historyOutcome 是逻辑操作在客户端侧的最终结果。
//
// 只有 ok 会进入 Porcupine 的成功历史：
//   - unknown：超时/结果未知，请求可能已经提交，也可能没有；
//   - error：确定失败（例如一直找不到 leader），请求没有成功；
//   - ok：客户端收到了成功响应，操作的效果必须在返回前可见。
type historyOutcome string

const (
	historyOK      historyOutcome = "ok"
	historyUnknown historyOutcome = "unknown"
	historyError   historyOutcome = "error"
)

// historyRecord 是 history.jsonl 的一行，也是 porcupine-history.jsonl 的一行。
//
// 时间戳统一使用“进程内单调时钟的纳秒偏移”（见 historyClock），
// 避免墙上时钟回拨把并发区间算错。Porcupine 只关心相对顺序。
type historyRecord struct {
	ID              uint64         `json:"id"`              // 逻辑操作 ID
	ClientID        int            `json:"client_id"`       // 客户端编号，对应 Porcupine 的 ClientId
	Op              string         `json:"op"`              // put / get
	Key             string         `json:"key"`             // 操作 key
	Value           string         `json:"value,omitempty"` // put 写入的值
	ReadValue       string         `json:"read_value,omitempty"`
	ClientRequestID string         `json:"client_request_id,omitempty"` // 一次逻辑写跨重试复用的 ID
	Attempts        int            `json:"attempts"`                    // 实际尝试次数
	CallNS          int64          `json:"call_ns"`                     // 逻辑操作开始（第一次调用前）
	ReturnNS        int64          `json:"return_ns"`                   // 成功返回或重试预算耗尽
	Outcome         historyOutcome `json:"outcome"`                     // ok / unknown / error
	NodeID          uint64         `json:"node_id,omitempty"`           // 成功尝试落在哪个节点
	Error           string         `json:"error,omitempty"`             // 失败原因（不参与判定）
}

// historyClock 提供全测试共享的单调时间基准。
//
// 多个 client 协程共享同一个 start；time.Since 使用单调时钟读数，
// 不受系统时间调整影响。调用方只读，天然并发安全。
type historyClock struct {
	start time.Time
}

func newHistoryClock() *historyClock {
	return &historyClock{start: time.Now()}
}

func (c *historyClock) now() int64 {
	return time.Since(c.start).Nanoseconds()
}

// historyRecorder 把逻辑操作追加写入两个 JSONL 文件。
//
// 多个 client 协程会并发调用 record，因此所有写文件与计数都放在互斥锁里。
// 成功操作会同时写 history.jsonl 和 porcupine-history.jsonl；unknown/error
// 只写前者，保证交给 Porcupine 的历史里没有“结果未知”的操作。
type historyRecorder struct {
	t *testing.T

	mu               sync.Mutex
	history          *bufio.Writer
	porcupineHistory *bufio.Writer
	historyFile      *os.File
	porcupineFile    *os.File

	total   int
	ok      int
	unknown int
	failed  int

	closeOnce sync.Once
}

func newHistoryRecorder(t *testing.T, dir string) *historyRecorder {
	t.Helper()

	historyPath := filepath.Join(dir, historyFilePath)
	porcupinePath := filepath.Join(dir, porcupineHistoryFilePath)
	hf, err := os.Create(historyPath)
	if err != nil {
		t.Fatalf("创建历史文件 %s: %v", historyPath, err)
	}
	pf, err := os.Create(porcupinePath)
	if err != nil {
		_ = hf.Close()
		t.Fatalf("创建 Porcupine 历史文件 %s: %v", porcupinePath, err)
	}

	r := &historyRecorder{
		t:                t,
		history:          bufio.NewWriter(hf),
		porcupineHistory: bufio.NewWriter(pf),
		historyFile:      hf,
		porcupineFile:    pf,
	}
	t.Cleanup(r.Close)
	t.Logf("客户端历史: %s；Porcupine 历史: %s", historyPath, porcupinePath)
	return r
}

// record 追加一条逻辑操作记录。调用方可以在任意协程调用。
func (r *historyRecorder) record(rec historyRecord) {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.total++
	switch rec.Outcome {
	case historyOK:
		r.ok++
	case historyUnknown:
		r.unknown++
	default:
		r.failed++
	}

	data, err := json.Marshal(rec)
	if err != nil {
		// 记录失败不能中断并发客户端；用 Errorf（而不是 Fatalf）保证
		// 其他 goroutine 仍能继续，最后测试仍会失败。
		r.t.Errorf("序列化历史记录失败: %v", err)
		return
	}
	line := append(data, '\n')

	if _, err := r.history.Write(line); err != nil {
		r.t.Errorf("写入 %s 失败: %v", historyFilePath, err)
	}
	// 只有 ok 的操作进入成功历史。unknown 不写：Porcupine 的输入是
	// “客户端确实观察到返回值的操作”，把 unknown 当成某个具体结果
	// 会制造假阳性/假阴性。
	if rec.Outcome == historyOK {
		if _, err := r.porcupineHistory.Write(line); err != nil {
			r.t.Errorf("写入 %s 失败: %v", porcupineHistoryFilePath, err)
		}
	}
}

// stats 返回当前计数，供测试结束时打印摘要。
func (r *historyRecorder) stats() (total, ok, unknown, failed int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.total, r.ok, r.unknown, r.failed
}

// Close 刷盘并关闭两个文件。可以重复调用。
//
// 通过 t.Cleanup 注册，失败（包括 Fatalf 提前返回）时也会落盘；
// 需要立即读取文件时（例如 unknown 语义测试）可以主动调用。
func (r *historyRecorder) Close() {
	r.closeOnce.Do(func() {
		r.mu.Lock()
		defer r.mu.Unlock()

		if err := r.history.Flush(); err != nil {
			r.t.Errorf("刷盘 %s 失败: %v", historyFilePath, err)
		}
		if err := r.porcupineHistory.Flush(); err != nil {
			r.t.Errorf("刷盘 %s 失败: %v", porcupineHistoryFilePath, err)
		}
		if err := r.historyFile.Close(); err != nil {
			r.t.Errorf("关闭 %s 失败: %v", historyFilePath, err)
		}
		if err := r.porcupineFile.Close(); err != nil {
			r.t.Errorf("关闭 %s 失败: %v", porcupineHistoryFilePath, err)
		}
	})
}

// readHistoryJSONL 读取并解析一个 JSONL 历史文件。
// 测试用它验证“unknown 确实被写进 history.jsonl、但没有进入成功历史”。
func readHistoryJSONL(t *testing.T, path string) []historyRecord {
	t.Helper()

	f, err := os.Open(path)
	if err != nil {
		t.Fatalf("打开历史文件 %s: %v", path, err)
	}
	defer f.Close()

	var records []historyRecord
	scanner := bufio.NewScanner(f)
	// 单行可能包含较长的 key/value；把默认 64KB 上限放宽到 1MB。
	scanner.Buffer(make([]byte, 0, 64*1024), 1024*1024)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		var rec historyRecord
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			t.Fatalf("解析历史行 %q: %v", line, err)
		}
		records = append(records, rec)
	}
	if err := scanner.Err(); err != nil {
		t.Fatalf("读取历史文件 %s: %v", path, err)
	}
	return records
}

// historyInput 是 Porcupine 模型看到的操作输入。
type historyInput struct {
	Op    string // put / get
	Key   string
	Value string // put 写入的值；get 不使用
}

// kvPorcupineModel 返回 KV 存储的线性一致性模型。
//
// 状态是 map[string]string；按 key 分区后每个 partition 实际上只含一个 key。
// Step 必须是纯函数：put 克隆一份 map 再写入，get 只读并比较。
func kvPorcupineModel() porcupine.Model {
	return porcupine.Model{
		Partition: partitionByKey,
		Init: func() interface{} {
			return map[string]string{}
		},
		Step: func(state interface{}, input interface{}, output interface{}) (bool, interface{}) {
			m := state.(map[string]string)
			in := input.(historyInput)

			switch in.Op {
			case historyOpPut:
				// put 在任何状态都可执行；新状态是“旧状态 + 该 key 的新值”。
				next := make(map[string]string, len(m)+1)
				maps.Copy(next, m)
				next[in.Key] = in.Value
				return true, next

			case historyOpGet:
				// get 的返回值必须等于当前状态。key 不存在时 MVCC 返回
				// ErrKeyNotFound，客户端把它映射成空字符串。
				want, ok := output.(string)
				if !ok {
					return false, m
				}
				got, exists := m[in.Key]
				if !exists {
					got = ""
				}
				return got == want, m
			}
			return false, m
		},
		Equal: func(a, b interface{}) bool {
			return maps.Equal(a.(map[string]string), b.(map[string]string))
		},
		Hash: func(state interface{}) uint64 {
			// 必须满足 Equal(a,b) ⇒ Hash(a)==Hash(b)。
			// 按 key 排序后再喂给 FNV，避免 Go map 的随机遍历顺序影响哈希。
			m := state.(map[string]string)
			h := fnv.New64a()
			for _, key := range slices.Sorted(maps.Keys(m)) {
				_, _ = h.Write([]byte(key))
				_, _ = h.Write([]byte{0})
				_, _ = h.Write([]byte(m[key]))
				_, _ = h.Write([]byte{0xff})
			}
			return h.Sum64()
		},
		DescribeOperation: func(input interface{}, output interface{}) string {
			in := input.(historyInput)
			if in.Op == historyOpPut {
				return fmt.Sprintf("put(%q, %q)", in.Key, in.Value)
			}
			return fmt.Sprintf("get(%q) -> %q", in.Key, output)
		},
		DescribeState: func(state interface{}) string {
			m := state.(map[string]string)
			var b strings.Builder
			b.WriteString("{")
			for i, key := range slices.Sorted(maps.Keys(m)) {
				if i > 0 {
					b.WriteString(", ")
				}
				fmt.Fprintf(&b, "%q: %q", key, m[key])
			}
			b.WriteString("}")
			return b.String()
		},
	}
}

// partitionByKey 把历史按 key 拆成互相独立的 partition。
//
// 正确性前提：本项目的 KV 操作只影响自己的 key；不同 key 之间没有事务
// 依赖（主用例的历史只包含 put/get，不包含跨 key 的 Txn）。这个前提不成立
// 时不能这样分区。
func partitionByKey(history []porcupine.Operation) [][]porcupine.Operation {
	groups := make(map[string][]porcupine.Operation)
	keys := make([]string, 0)
	for _, op := range history {
		key := op.Input.(historyInput).Key
		if _, ok := groups[key]; !ok {
			keys = append(keys, key)
		}
		groups[key] = append(groups[key], op)
	}
	// 固定 partition 顺序，便于多次运行得到相同的失败现场。
	slices.Sort(keys)

	out := make([][]porcupine.Operation, 0, len(keys))
	for _, key := range keys {
		out = append(out, groups[key])
	}
	return out
}

// historyClientConfig 控制一次逻辑操作的重试预算。
//
// AttemptTimeout 是单次尝试的预算；MaxAttempts 是总尝试次数。
// 健康集群上第一次就会成功，参数只影响故障场景的行为。
type historyClientConfig struct {
	AttemptTimeout time.Duration
	LeaderTimeout  time.Duration
	MaxAttempts    int
	RetryDelay     time.Duration
}

func defaultHistoryClientConfig() historyClientConfig {
	return historyClientConfig{
		// 单次 3s 足够覆盖正常 Raft 提交与 ReadIndex；健康集群不会用到重试。
		AttemptTimeout: 3 * time.Second,
		LeaderTimeout:  2 * time.Second,
		MaxAttempts:    3,
		RetryDelay:     10 * time.Millisecond,
	}
}

// historyClient 是一个按顺序发起逻辑操作的测试客户端。
//
// 多个 historyClient 可以并发运行；每个 client 内部是同步的，因此它的
// 本地 history 切片不需要加锁。递归调用链里刻意不使用 t.Fatalf：
// 这些方法会从测试启动的 goroutine 运行，而 FailNow 只能在测试 goroutine
// 里调用；失败通过返回 error / historyRecord 表达。
type historyClient struct {
	cluster *testCluster
	id      int
	clock   *historyClock
	rec     *historyRecorder
	cfg     historyClientConfig

	// forcedLeader 非 nil 时永远把写请求发给它（unknown 语义测试用）。
	forcedLeader *testNode

	// leader 缓存最近一次成功使用的 leader，失败后清空以触发重新发现。
	leader *testNode
	readRR int

	opSeq  uint64 // 逻辑操作序号，用于生成全局唯一的记录 ID
	putSeq uint64 // 写操作序号，用于生成一次逻辑写的客户端请求 ID

	history []porcupine.Operation // 只包含成功操作
}

func newHistoryClient(c *testCluster, id int, clock *historyClock, rec *historyRecorder,
	cfg historyClientConfig) *historyClient {
	return &historyClient{
		cluster: c,
		id:      id,
		clock:   clock,
		rec:     rec,
		cfg:     cfg,
	}
}

// nextLogicalID 生成一个逻辑操作 ID：高位是 client 编号，低位是序号。
// 只用于日志和 Porcupine Metadata，不参与幂等判定。
func (h *historyClient) nextLogicalID() uint64 {
	h.opSeq++
	return uint64(h.id)<<32 | h.opSeq
}

// put 执行一次逻辑写。
//
// 重试时复用同一个 ClientRequestID：如果某次尝试已经提交但响应超时，
// 重试日志会在状态机幂等表里命中，不会重复执行。逻辑操作的 Call 取第一次
// 调用前的时间，Return 取最终成功（或预算耗尽）的时间。
func (h *historyClient) put(key, value string) historyRecord {
	rec := historyRecord{
		ID:              h.nextLogicalID(),
		ClientID:        h.id,
		Op:              historyOpPut,
		Key:             key,
		Value:           value,
		ClientRequestID: fmt.Sprintf("lin-put-%d-%d", h.id, h.putSeq),
	}
	h.putSeq++

	rec.CallNS = h.clock.now()
	sawTimeout := false
	var lastErr error
	attempts := 0

	for attempts < h.cfg.MaxAttempts {
		attempts++

		leader, err := h.leaderForWrite()
		if err != nil {
			lastErr = err
			if attempts < h.cfg.MaxAttempts {
				time.Sleep(h.cfg.RetryDelay)
			}
			continue
		}

		err = h.cluster.proposePutWithClientID(
			leader, rec.ClientRequestID, key, value, h.cfg.AttemptTimeout)
		if err == nil {
			rec.Attempts = attempts
			rec.ReturnNS = h.clock.now()
			rec.Outcome = historyOK
			rec.NodeID = leader.id
			h.history = append(h.history, porcupine.Operation{
				ClientId: h.id,
				Input:    historyInput{Op: historyOpPut, Key: key, Value: value},
				Call:     rec.CallNS,
				Output:   nil,
				Return:   rec.ReturnNS,
				Metadata: rec.ID,
			})
			h.rec.record(rec)
			return rec
		}

		lastErr = err
		if isTimeoutError(err) {
			// 写入已经入队但没等到应用：结果未知，可能已经提交。
			sawTimeout = true
		}
		// 只有非固定 leader 模式才重新发现；unknown 测试需要一直打到
		// 被隔离的旧 leader，否则会“聪明地”绕开故障，测不到超时路径。
		if h.forcedLeader == nil {
			h.leader = nil
		}
		if attempts < h.cfg.MaxAttempts {
			time.Sleep(h.cfg.RetryDelay)
		}
	}

	rec.Attempts = attempts
	rec.ReturnNS = h.clock.now()
	rec.Outcome = failureOutcome(sawTimeout)
	rec.Error = errString(lastErr)
	h.rec.record(rec)
	return rec
}

// get 执行一次逻辑线性读。
//
// 每个 attempt 换一个节点，通过 ReadIndex 等到本地状态机应用了读开始前
// 已提交的全部日志，再读 MVCC。ReadIndex 失败是合法的活性降级，重试即可；
// 整个逻辑操作超时才记为 unknown。
func (h *historyClient) get(key string) historyRecord {
	rec := historyRecord{
		ID:       h.nextLogicalID(),
		ClientID: h.id,
		Op:       historyOpGet,
		Key:      key,
	}
	rec.CallNS = h.clock.now()

	sawTimeout := false
	var lastErr error
	attempts := 0

	for attempts < h.cfg.MaxAttempts {
		attempts++

		n, err := h.nextReadNode()
		if err != nil {
			lastErr = err
			if attempts < h.cfg.MaxAttempts {
				time.Sleep(h.cfg.RetryDelay)
			}
			continue
		}

		value, err := h.cluster.readLinearOnce(n, key, h.cfg.AttemptTimeout)
		if err == nil {
			rec.Attempts = attempts
			rec.ReturnNS = h.clock.now()
			rec.Outcome = historyOK
			rec.NodeID = n.id
			rec.ReadValue = value
			h.history = append(h.history, porcupine.Operation{
				ClientId: h.id,
				Input:    historyInput{Op: historyOpGet, Key: key},
				Call:     rec.CallNS,
				Output:   value,
				Return:   rec.ReturnNS,
				Metadata: rec.ID,
			})
			h.rec.record(rec)
			return rec
		}

		lastErr = err
		if isTimeoutError(err) {
			sawTimeout = true
		}
		if attempts < h.cfg.MaxAttempts {
			time.Sleep(h.cfg.RetryDelay)
		}
	}

	rec.Attempts = attempts
	rec.ReturnNS = h.clock.now()
	rec.Outcome = failureOutcome(sawTimeout)
	rec.Error = errString(lastErr)
	h.rec.record(rec)
	return rec
}

// leaderForWrite 返回当前可写的 leader。
//
// 缓存命中时只读一次 Status 验证；缓存失效后通过 agreedLeaderAmong
// 等到所有存活节点对 leader 的认知一致，避免把“刚刚切换中的瞬时 leader”
// 当成稳定 leader。找不到时返回 error，由调用方计入一次失败尝试。
func (h *historyClient) leaderForWrite() (*testNode, error) {
	if h.forcedLeader != nil {
		return h.forcedLeader, nil
	}

	if h.leader != nil {
		st, err := h.leader.rn.Status()
		if err == nil && st.State == "Leader" && st.LeaderID == h.leader.id {
			return h.leader, nil
		}
		h.leader = nil
	}

	deadline := time.Now().Add(h.cfg.LeaderTimeout)
	for {
		if id, ok := h.cluster.agreedLeaderAmong(h.cluster.activeIDs()); ok {
			leader := h.cluster.nodes[id]
			if leader != nil {
				h.leader = leader
				return leader, nil
			}
		}
		if time.Now().After(deadline) {
			return nil, fmt.Errorf("history client %d: %s 内没有找到稳定 leader",
				h.id, h.cfg.LeaderTimeout)
		}
		time.Sleep(pollInterval)
	}
}

// nextReadNode 在存活节点之间轮询，尽量覆盖每个节点的 ReadIndex 路径。
func (h *historyClient) nextReadNode() (*testNode, error) {
	ids := h.cluster.activeIDs()
	if len(ids) == 0 {
		return nil, errors.New("history client: 没有可读节点")
	}
	id := ids[h.readRR%len(ids)]
	h.readRR++
	n := h.cluster.nodes[id]
	if n == nil {
		return nil, fmt.Errorf("history client: node %d 未运行", id)
	}
	return n, nil
}

// readLinearOnce 在指定节点执行一次 ReadIndex + 本地读。
//
// 与 tryLinearRead 的区别：这里不做内部重试，把“这一次尝试”的预算交给
// 调用方，客户端历史才能准确记录每次尝试的起止时间与结果。
func (c *testCluster) readLinearOnce(n *testNode, key string, timeout time.Duration) (string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	if err := n.rn.ReadIndex(ctx); err != nil {
		return "", fmt.Errorf("node %d ReadIndex %q: %w", n.id, key, err)
	}

	value, err := n.kv.Get(key)
	if errors.Is(err, mvcc.ErrKeyNotFound) {
		// key 不存在在 KV 模型里就是空字符串；不能把它当成失败，
		// 否则 get 不存在的 key 会被误记成 unknown。
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("node %d Get %q: %w", n.id, key, err)
	}
	return value, nil
}

// isTimeoutError 判断一次尝试失败是否属于“结果未知”。
//
// Propose 成功但 waiter 超时、ReadIndex 超时都会包装 context 的错误；
// 这类失败不能断言请求没有生效，因此整个逻辑操作只能记为 unknown。
func isTimeoutError(err error) bool {
	return errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled)
}

// failureOutcome 把“尝试预算耗尽”映射成 unknown 或 error。
//
// 只要过程中出现过一次超时，就无法排除“请求已经提交、只是响应丢了”，
// 必须按 unknown 处理；如果所有失败都是确定性的（例如一直没找到 leader），
// 记为 error。
func failureOutcome(sawTimeout bool) historyOutcome {
	if sawTimeout {
		return historyUnknown
	}
	return historyError
}

func errString(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}
