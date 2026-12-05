package integration

// 失败现场（artifact）收集。
//
// 为什么要有这一层：
//   - 故障测试的失败往往只在特定时序出现，关掉测试进程后现场就没了；
//   - 只有断言消息（“摘要不一致”）不足以定位，需要节点状态、各节点摘要、
//     各节点 WAL/bbolt 目录和当时的日志；
//   - 随机故障必须连同 seed 一起保存，才能用同一条命令复现。
//
// 目录布局（默认在系统临时目录下，可用 MINI_ETCD_TEST_ARTIFACTS 覆盖根目录）：
//
//	<root>/<TestName>-<timestamp>/
//	  meta.json     测试名、seed、重跑命令、Go 版本、数据目录
//	  status.json   每个节点的 NodeStatus / StateDigest / faultTransport 计数
//	  events.log    Go log 输出（节点启动、恢复、快照、错误等）
//	  data/         各节点的 wal / snap / backend，原样保留
//
// 测试成功时整个目录删除；失败时保留并在日志里打印路径与重跑命令。
// 设置 MINI_ETCD_KEEP_ARTIFACTS=1 可以让成功用例也保留，便于本地观察。
// 运行示例：
// MINI_ETCD_KEEP_ARTIFACTS=1 \
//   go test -race -count=1 -v ./test/integration/ \
//   -run '^TestClusterElectsLeaderWithinBudget$'
//
// 注意：为了让 events.log 收到节点的 log.Printf 输出，这里临时重定向了
// 标准库全局 logger。因此本包测试不能使用 t.Parallel（当前也没有使用）。

import (
	"encoding/json"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"testing"
	"time"

	"mini-etcd/internal/apply"
	"mini-etcd/internal/raftnode"
)

const (
	// 默认把现场放在系统临时目录，避免污染仓库；
	// 失败时终端会打印完整路径，复制即可。
	defaultArtifactRoot = "mini-etcd-fault-artifacts"
	artifactRootEnv     = "MINI_ETCD_TEST_ARTIFACTS"
	keepArtifactsEnv    = "MINI_ETCD_KEEP_ARTIFACTS"
)

// artifactStore 管理一次 testCluster 生命周期的现场目录与日志重定向。
type artifactStore struct {
	dir     string
	dataDir string
	started time.Time

	logFile  *os.File
	prevLog  io.Writer
	restored bool
}

func newArtifactStore(t *testing.T) *artifactStore {
	t.Helper()

	root := os.Getenv(artifactRootEnv)
	if root == "" {
		root = filepath.Join(os.TempDir(), defaultArtifactRoot)
	}
	if err := os.MkdirAll(root, 0o755); err != nil {
		t.Fatalf("创建故障现场根目录 %s: %v", root, err)
	}

	// 测试名里的 / 会形成子目录；替换成 _，保证一次运行一个平铺目录。
	name := strings.NewReplacer("/", "_", " ", "_").Replace(t.Name())
	dir, err := os.MkdirTemp(root, name+"-")
	if err != nil {
		t.Fatalf("创建故障现场目录: %v", err)
	}

	dataDir := filepath.Join(dir, "data")
	if err := os.MkdirAll(dataDir, 0o755); err != nil {
		_ = os.RemoveAll(dir)
		t.Fatalf("创建故障测试数据目录 %s: %v", dataDir, err)
	}

	logFile, err := os.OpenFile(filepath.Join(dir, "events.log"),
		os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		_ = os.RemoveAll(dir)
		t.Fatalf("创建事件日志: %v", err)
	}

	a := &artifactStore{
		dir:     dir,
		dataDir: dataDir,
		started: time.Now(),
		logFile: logFile,
		prevLog: log.Writer(),
	}
	// 同时写 stderr（-v 时仍能看到）和文件；log 包内部有锁，
	// 多个节点 goroutine 的写不会交错到半行。
	log.SetOutput(io.MultiWriter(os.Stderr, logFile))
	return a
}

// restoreLog 在节点全部停止后调用：先恢复全局 logger，再关闭文件，
// 避免 Raft goroutine 在文件关闭后继续写日志。
func (a *artifactStore) restoreLog() {
	if a.restored {
		return
	}
	a.restored = true
	log.SetOutput(a.prevLog)
	_ = a.logFile.Close()
}

// keepOnSuccess 判断是否保留成功用例的现场。
func keepOnSuccess() bool {
	return os.Getenv(keepArtifactsEnv) != ""
}

// metaArtifact 是 meta.json 的结构。
// 字段全部导出，后续可以直接用 jq 读取 seed 并拼接重跑命令。
type metaArtifact struct {
	Test      string `json:"test"`
	Seed      int64  `json:"seed"`
	Rerun     string `json:"rerun"`
	StartedAt string `json:"started_at"`
	FailedAt  string `json:"failed_at"`
	GoVersion string `json:"go_version"`
	GOOS      string `json:"goos"`
	GOARCH    string `json:"goarch"`
	DataDir   string `json:"data_dir"`
	Reason    string `json:"reason"`
}

// statusArtifact 是 status.json 的结构。
// 这里不依赖 Prometheus：同一进程里的多节点指标会互相覆盖。
type statusArtifact struct {
	Test     string         `json:"test"`
	Seed     int64          `json:"seed"`
	Reason   string         `json:"reason"`
	Captured string         `json:"captured_at"`
	Nodes    []nodeArtifact `json:"nodes"`
	Links    []linkArtifact `json:"links"`
}

type nodeArtifact struct {
	ID          uint64               `json:"id"`
	Running     bool                 `json:"running"`
	DataDir     string               `json:"data_dir"`
	Status      *raftnode.NodeStatus `json:"status,omitempty"`
	StatusError string               `json:"status_error,omitempty"`
	Digest      *apply.StateDigest   `json:"digest,omitempty"`
	DigestError string               `json:"digest_error,omitempty"`
	Transport   *faultStats          `json:"transport,omitempty"`
}

// linkArtifact 把有向链路策略展开成 JSON，便于确认失败时故障是否真的生效。
type linkArtifact struct {
	From      uint64 `json:"from"`
	To        uint64 `json:"to"`
	Drop      bool   `json:"drop"`
	Duplicate bool   `json:"duplicate"`
}

// dumpArtifacts 在节点仍然运行时抓取现场。
// 调用方必须先 dump 再 close：关掉 Raft/backend 后 Status 与 StateDigest 都不可读，
// 但数据目录会保留在 data/ 下。
func (c *testCluster) dumpArtifacts(reason string) {
	t := c.t
	t.Helper()

	now := time.Now()
	meta := metaArtifact{
		Test:      t.Name(),
		Seed:      c.seed,
		Rerun:     rerunCommand(t.Name(), c.seed),
		StartedAt: c.artifacts.started.Format(time.RFC3339Nano),
		FailedAt:  now.Format(time.RFC3339Nano),
		GoVersion: runtime.Version(),
		GOOS:      runtime.GOOS,
		GOARCH:    runtime.GOARCH,
		DataDir:   c.artifacts.dataDir,
		Reason:    reason,
	}

	status := statusArtifact{
		Test:     t.Name(),
		Seed:     c.seed,
		Reason:   reason,
		Captured: now.Format(time.RFC3339Nano),
		Nodes:    make([]nodeArtifact, 0, len(c.ids)),
		Links:    c.linkArtifacts(),
	}

	for _, id := range c.ids {
		node := nodeArtifact{
			ID:      id,
			DataDir: filepath.Join(c.artifacts.dataDir, fmt.Sprintf("node-%d", id)),
		}
		n := c.nodes[id]
		if n == nil {
			// 停止的节点保留数据目录；无法读取实时 Status，避免把“没运行”误报成错误。
			status.Nodes = append(status.Nodes, node)
			continue
		}
		node.Running = true
		if st, err := n.rn.Status(); err != nil {
			node.StatusError = err.Error()
		} else {
			node.Status = &st
		}
		if d, err := n.ap.StateDigest(); err != nil {
			node.DigestError = err.Error()
		} else {
			node.Digest = &d
		}
		stats := n.ft.stats()
		node.Transport = &stats
		status.Nodes = append(status.Nodes, node)
	}

	writeJSON := func(name string, v any) {
		path := filepath.Join(c.artifacts.dir, name)
		data, err := json.MarshalIndent(v, "", "  ")
		if err != nil {
			t.Logf("故障现场 %s 序列化失败: %v", name, err)
			return
		}
		if err := os.WriteFile(path, append(data, '\n'), 0o644); err != nil {
			t.Logf("故障现场 %s 写入失败: %v", name, err)
		}
	}
	writeJSON("meta.json", meta)
	writeJSON("status.json", status)
}

// linkArtifacts 读取共享的有向链路策略表。
// 只导出非空规则；空规则表示链路健康，不需要在 JSON 里重复。
func (c *testCluster) linkArtifacts() []linkArtifact {
	c.links.mu.RLock()
	defer c.links.mu.RUnlock()

	out := make([]linkArtifact, 0, len(c.links.rules))
	for key, rule := range c.links.rules {
		if !rule.drop && !rule.duplicate {
			continue
		}
		out = append(out, linkArtifact{
			From:      key.from,
			To:        key.to,
			Drop:      rule.drop,
			Duplicate: rule.duplicate,
		})
	}
	// map 顺序不稳定；按 from,to 排序，便于多次运行 diff。
	sort.Slice(out, func(i, j int) bool {
		if out[i].From != out[j].From {
			return out[i].From < out[j].From
		}
		return out[i].To < out[j].To
	})
	return out
}

// finish 是 testCluster 唯一的 t.Cleanup：
//  1. 失败时先抓现场（节点还活着）；
//  2. 按生产顺序关闭所有节点；
//  3. 恢复全局 logger；
//  4. 成功且未要求保留时删除临时现场目录。
func (c *testCluster) finish() {
	failed := c.t.Failed()
	if failed {
		c.dumpArtifacts("测试失败，抓取最终状态")
	}

	c.close()
	c.artifacts.restoreLog()

	if failed {
		c.t.Logf("故障现场已保存: %s", c.artifacts.dir)
		c.t.Logf("重跑命令: %s", rerunCommand(c.t.Name(), c.seed))
		return
	}
	if keepOnSuccess() {
		c.t.Logf("测试通过，按要求保留故障现场: %s", c.artifacts.dir)
		return
	}
	if err := os.RemoveAll(c.artifacts.dir); err != nil {
		c.t.Logf("清理故障现场 %s 失败: %v", c.artifacts.dir, err)
	}
}
