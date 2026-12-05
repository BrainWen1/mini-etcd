package integration

// 客户端历史 + Porcupine 线性一致性检查。
//
// 三个用例分别验证不同层次：
//
//   - TestPorcupineKVModelSanity：先证明模型本身会拒绝非法历史。否则
//     “1 万条全部通过”可能只是因为 Step 永远返回 true，检查毫无意义。
//   - TestHistoryUnknownResult：证明超时的逻辑写被记为 unknown，只写进
//     history.jsonl，不进入交给 Porcupine 的成功历史；恢复后新的操作正常
//     进入历史。
//   - TestLinearizabilityPorcupine：在健康 3 节点集群上并发执行 1 万条
//     put/get，写走 Raft 提交、读走 ReadIndex，最后用 Porcupine 检查
//     完整成功历史是否线性一致。
//
// 为什么这比“多发几个请求看返回值”强：
//   并发客户端的历史里，单个请求的成功/失败无法证明整体顺序自洽；
//   Porcupine 会搜索所有满足调用/返回区间的线性化顺序，若不存在则判定
//   违例，并生成可交互的 porcupine.html 现场。

import (
	"fmt"
	"math/rand"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/anishathalye/porcupine"
)

// linearizabilityBudget 是 Porcupine 搜索线性化顺序的总预算。
// 健康集群的历史通常远低于这个值；超时返回 Unknown，测试会明确失败，
// 不会把“没判完”当成“通过”。
const linearizabilityBudget = 90 * time.Second

// TestPorcupineKVModelSanity 验证模型与分区逻辑本身是有效的。
//
// 这里使用手工构造的最小历史：如果模型连“写 v1 后读到 v0”都判为合法，
// 后面的 1 万条检查就失去了意义。
func TestPorcupineKVModelSanity(t *testing.T) {
	model := kvPorcupineModel()

	legal := []porcupine.Operation{
		{
			ClientId: 0,
			Input:    historyInput{Op: historyOpPut, Key: "k", Value: "v1"},
			Call:     0,
			Output:   nil,
			Return:   10,
		},
		{
			ClientId: 1,
			Input:    historyInput{Op: historyOpGet, Key: "k"},
			Call:     20,
			Output:   "v1",
			Return:   30,
		},
	}
	if res := porcupine.CheckOperationsTimeout(model, legal, time.Second); res != porcupine.Ok {
		t.Fatalf("合法历史被判定为 %s，模型/分区有误", res)
	}

	// 并发区间允许读旧值：get 的 [10,20] 与 put 的 [0,50] 重叠，
	// 可以把 get 线性化到 put 之前。
	concurrent := []porcupine.Operation{
		{
			ClientId: 0,
			Input:    historyInput{Op: historyOpPut, Key: "k", Value: "v1"},
			Call:     0,
			Output:   nil,
			Return:   50,
		},
		{
			ClientId: 1,
			Input:    historyInput{Op: historyOpGet, Key: "k"},
			Call:     10,
			Output:   "",
			Return:   20,
		},
	}
	if res := porcupine.CheckOperationsTimeout(model, concurrent, time.Second); res != porcupine.Ok {
		t.Fatalf("并发读旧值的历史被判定为 %s，间隔语义有误", res)
	}

	illegal := []porcupine.Operation{
		{
			ClientId: 0,
			Input:    historyInput{Op: historyOpPut, Key: "k", Value: "v1"},
			Call:     0,
			Output:   nil,
			Return:   10,
		},
		{
			ClientId: 1,
			Input:    historyInput{Op: historyOpGet, Key: "k"},
			Call:     20,
			Output:   "v0", // put 已经返回 v1，顺序读不可能读到 v0
			Return:   30,
		},
	}
	if res := porcupine.CheckOperationsTimeout(model, illegal, time.Second); res != porcupine.Illegal {
		t.Fatalf("非法历史被判定为 %s，模型没有真正检查返回值", res)
	}
}

// TestHistoryUnknownResult 验证 unknown-result 语义。
//
// 场景：先隔离 leader，再把写请求固定发给它。旧 leader 仍然自认为 leader，
// Propose 会成功入队，但没有多数派、永远不会提交，客户端只能超时。
// 这类请求必须记成 unknown，且不能进入 Porcupine 的成功历史。
//
// 恢复链路后，新 client 的写和读正常成功，证明“unknown 被排除”不是
// 把所有操作都丢掉了。
func TestHistoryUnknownResult(t *testing.T) {
	c, leader := startReadyCluster(t)
	clock := newHistoryClock()
	recorder := newHistoryRecorder(t, c.artifacts.dir)

	// 短预算让两次超时尝试在 1 秒内结束，同时覆盖“重试复用同一个
	// ClientRequestID”的路径。
	cfg := historyClientConfig{
		AttemptTimeout: 150 * time.Millisecond,
		LeaderTimeout:  200 * time.Millisecond,
		MaxAttempts:    2,
		RetryDelay:     5 * time.Millisecond,
	}
	client := newHistoryClient(c, 0, clock, recorder, cfg)
	client.forcedLeader = leader

	// 只隔离 leader：多数派会另选 leader，但旧 leader 在 CheckQuorum=false
	// 的配置下不会因为收不到响应而主动下台，仍会接受（但无法提交）提议。
	c.isolate(leader.id)

	unknownRec := client.put("unknown-key", "v")
	if unknownRec.Outcome != historyUnknown {
		t.Fatalf("被隔离 leader 上的写 outcome=%q, want %q（error=%s）",
			unknownRec.Outcome, historyUnknown, unknownRec.Error)
	}
	if unknownRec.Attempts != cfg.MaxAttempts {
		t.Fatalf("unknown 写 attempts=%d, want %d", unknownRec.Attempts, cfg.MaxAttempts)
	}
	if len(client.history) != 0 {
		t.Fatalf("unknown 写不应进入成功历史，实际有 %d 条", len(client.history))
	}
	t.Logf("unknown 语义通过: key=%q attempts=%d err=%s",
		unknownRec.Key, unknownRec.Attempts, unknownRec.Error)

	// 恢复链路。等三节点重新对 leader 达成一致，再用一个没有缓存旧 leader
	// 的新 client 完成一次写和一次读。
	c.healAll()
	c.waitLeader(applyBudget)

	recovered := newHistoryClient(c, 1, clock, recorder, defaultHistoryClientConfig())
	putRec := recovered.put("after-heal", "ok")
	if putRec.Outcome != historyOK {
		t.Fatalf("恢复后的写 outcome=%q, want ok（err=%s）", putRec.Outcome, putRec.Error)
	}
	getRec := recovered.get("after-heal")
	if getRec.Outcome != historyOK {
		t.Fatalf("恢复后的读 outcome=%q, want ok（err=%s）", getRec.Outcome, getRec.Error)
	}
	if getRec.ReadValue != "ok" {
		t.Fatalf("恢复后读到 %q, want %q", getRec.ReadValue, "ok")
	}
	if len(recovered.history) != 2 {
		t.Fatalf("恢复后的成功历史有 %d 条, want 2", len(recovered.history))
	}

	// 立即刷盘后按文件内容断言，确认真实落盘格式而不只是内存计数。
	recorder.Close()

	all := readHistoryJSONL(t, filepath.Join(c.artifacts.dir, historyFilePath))
	if len(all) != 3 {
		t.Fatalf("history.jsonl 有 %d 行, want 3（unknown + put + get）", len(all))
	}
	if all[0].Outcome != historyUnknown {
		t.Fatalf("第一条记录 outcome=%q, want unknown", all[0].Outcome)
	}
	if all[0].ClientRequestID == "" {
		t.Fatal("unknown 写没有记录 client_request_id，无法证明重试复用同一 ID")
	}
	if all[0].Attempts != cfg.MaxAttempts {
		t.Fatalf("unknown 写落盘 attempts=%d, want %d", all[0].Attempts, cfg.MaxAttempts)
	}
	if all[1].Outcome != historyOK || all[2].Outcome != historyOK {
		t.Fatalf("后两条记录 outcome=%q,%q, want ok,ok", all[1].Outcome, all[2].Outcome)
	}

	success := readHistoryJSONL(t, filepath.Join(c.artifacts.dir, porcupineHistoryFilePath))
	if len(success) != 2 {
		t.Fatalf("%s 有 %d 行, want 2（unknown 必须被排除）",
			porcupineHistoryFilePath, len(success))
	}
	for _, rec := range success {
		if rec.Outcome != historyOK {
			t.Fatalf("成功历史里出现 outcome=%q 的记录", rec.Outcome)
		}
	}
}

// TestLinearizabilityPorcupine 是主验收用例：1 万条并发历史。
//
// 工作负载：
//   - 4 个 client 各顺序执行 2500 条逻辑操作；
//   - 60% put、40% get，key 从 8 个 key 中随机选择；
//   - put 走当前稳定 leader（服务端路径的 Raft 提交核心）；
//   - get 轮询 3 个节点，走 ReadIndex 线性读；
//   - 每次逻辑操作有独立的 Call/Return 时间戳，重试复用 ClientRequestID。
//
// 健康集群上不应该出现 unknown；测试显式断言 ok == 总操作数，避免
// “大量超时被排除后历史为空，Porcupine 当然通过”的伪通过。
func TestLinearizabilityPorcupine(t *testing.T) {
	const (
		clients  = 4
		keyCount = 8
	)

	totalOps := 10000
	if testing.Short() {
		// make test-fault / 本地快速回归用 1000 条；完整验收用 1 万条。
		totalOps = 1000
		t.Logf("short 模式：线性一致性操作数降为 %d", totalOps)
	}

	c, leader := startReadyCluster(t)
	t.Logf("线性一致性检查: nodes=%v leader=%d ops=%d clients=%d keys=%d seed=%d",
		c.ids, leader.id, totalOps, clients, keyCount, c.seed)

	clock := newHistoryClock()
	recorder := newHistoryRecorder(t, c.artifacts.dir)

	histories := make([][]porcupine.Operation, clients)
	start := time.Now()

	var wg sync.WaitGroup
	for clientID := range clients {
		ops := totalOps / clients
		if clientID < totalOps%clients {
			ops++
		}

		wg.Add(1)
		go func(clientID, ops int) {
			defer wg.Done()

			// 每个 client 独立随机源：同一个 seed 可复现同一条操作序列，
			// 又不会因为 goroutine 调度不同而互相消耗随机数。
			rng := rand.New(rand.NewSource(c.seed + int64(clientID)*7919))
			client := newHistoryClient(c, clientID, clock, recorder,
				defaultHistoryClientConfig())

			for i := range ops {
				key := fmt.Sprintf("lin-key-%02d", rng.Intn(keyCount))
				if rng.Intn(100) < 60 {
					value := fmt.Sprintf("c%d-op%d", clientID, i)
					client.put(key, value)
				} else {
					client.get(key)
				}
			}
			histories[clientID] = client.history
		}(clientID, ops)
	}
	wg.Wait()

	recorder.Close()
	elapsed := time.Since(start)

	total, ok, unknown, failed := recorder.stats()
	if total != totalOps {
		t.Fatalf("记录到 %d 条逻辑操作, want %d", total, totalOps)
	}
	if unknown != 0 || failed != 0 {
		t.Fatalf("健康集群出现失败操作: unknown=%d failed=%d（应重试后成功）",
			unknown, failed)
	}
	if ok != totalOps {
		t.Fatalf("成功操作 %d 条, want %d", ok, totalOps)
	}

	history := make([]porcupine.Operation, 0, totalOps)
	for _, h := range histories {
		history = append(history, h...)
	}
	if len(history) != totalOps {
		t.Fatalf("交给 Porcupine 的历史有 %d 条, want %d", len(history), totalOps)
	}

	model := kvPorcupineModel()
	checkStart := time.Now()
	result := porcupine.CheckOperationsTimeout(model, history, linearizabilityBudget)
	checkElapsed := time.Since(checkStart)

	if result != porcupine.Ok {
		// 失败时再跑一次 verbose 检查，把反例渲染成 HTML 放到失败现场。
		// 节点数据目录、history.jsonl、porcupine-history.jsonl 也会由
		// artifactStore 一起保留，重跑命令里带着同一个 seed。
		if result == porcupine.Illegal {
			_, info := porcupine.CheckOperationsVerbose(model, history, linearizabilityBudget)
			htmlPath := filepath.Join(c.artifacts.dir, "porcupine.html")
			if err := porcupine.VisualizePath(model, info, htmlPath); err != nil {
				t.Logf("生成线性一致性可视化失败: %v", err)
			} else {
				t.Logf("线性一致性反例可视化: %s", htmlPath)
			}
		}
		t.Fatalf("Porcupine 判定 %s（checked=%d elapsed=%s budget=%s）；历史文件: %s",
			result, len(history), checkElapsed, linearizabilityBudget,
			filepath.Join(c.artifacts.dir, historyFilePath))
	}

	t.Logf("主验收用例通过: ops=%d（put/get 混合）elapsed=%s check=%s result=%s",
		totalOps, elapsed.Round(time.Millisecond), checkElapsed.Round(time.Millisecond), result)

	// 线性一致性检查之外再确认一次集群已经收敛：如果客户端看到的历史是
	// 线性一致的，但节点之间的持久化状态仍不一致，说明还有别的问题。
	// quiesce 会额外写一条探针，因此放在检查之后。
	c.quiesce(c.ids, applyBudget)
}
