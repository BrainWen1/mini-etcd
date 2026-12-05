//go:build process

package integration

// 真实进程 harness（I2 层）：启动三个真实的 mini-etcd 二进制，用 SIGKILL
// 模拟崩溃，并在同一个数据目录上重启。
//
// 为什么单独一层：
//   - 进程内测试即使调用 stopNode，也走的是正常的 Close 流程；它证明不了
//     “进程在任意时刻被 SIGKILL 后还能从磁盘恢复”；
//   - 真实进程会走 cmd/mini-etcd/main.go 的启动顺序：OpenWAL、bbolt、
//     LoadSnapshot、RestartNode、启动 gRPC。只有这一层能覆盖这条路径；
//   - SIGKILL 不会给 WAL/bbolt 任何刷盘或清理机会，是最接近掉电的进程级故障。
//
// 这个文件用 process 构建标签隔离：默认的 `go test ./...` 不会编译它，
// 因为它需要编译二进制、启动三个子进程，明显比进程内测试慢。入口是
// `make test-process`。进程测试必须串行：metrics 端口按 2112+id 固定，
// 并发启动两套同 ID 集群会冲突；当前测试没有使用 t.Parallel。

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"mini-etcd/pkg/client"

	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
)

const (
	// 真实进程的启动和选举比进程内 Tick=20ms 慢：默认 ElectionTick=10，
	// 即 TickInterval=100ms，选举超时约 1s；再加上 main 启动 gRPC 前的 2s
	// 等待，用 15s 作为选主/就绪预算。
	processElectionBudget = 15 * time.Second
	processReadyBudget    = 15 * time.Second
	processRestartBudget  = 20 * time.Second
	processApplyBudget    = 10 * time.Second

	// 轮询间隔不用太短：每次探测都是一次真实 gRPC 调用，100ms 足够让
	// 选举和日志重放推进，又不会让测试自己制造过多负载。
	processPollInterval = 100 * time.Millisecond

	// 同一个 Leader 连续稳定这段时间才返回，避免采样到选举切换中的瞬时状态。
	processStableWindow = 300 * time.Millisecond

	// 和 grpcapi.forwardedKey 保持一致。该常量在 grpcapi 里是私有的，
	// 测试通过请求头复用服务端的“禁止二次转发”逻辑：只有真正的 Leader
	// 会执行这个写请求，Follower 收到带标记的请求会直接返回 Unavailable。
	processForwardedKey = "x-mini-etcd-forwarded"
)

// processNode 描述一个真实子进程及其 gRPC 客户端。
//
// readClient 不带转发标记，用于普通读写：写请求如果落到 Follower，会走
// 服务端真实的 Follower -> Leader gRPC 转发。probeClient 固定带转发标记，
// 用于判断谁是 Leader：Follower 不会替它转发，只有 Leader 能写成功。
type processNode struct {
	id       uint64
	raftAddr string
	grpcAddr string

	readClient  *client.Client
	probeClient *client.Client

	cmd     *exec.Cmd
	logPath string
	starts  int    // 记录第几次启动；重启后日志文件名会带上序号
	exit    string // Wait 之后的退出状态，供失败现场记录
}

// running 判断子进程是否还在运行。
// Wait 之前 ProcessState 仍为 nil，所以这里只看 ProcessState；
// 进程异常退出时，轮询 gRPC 会失败，超时信息里会带上日志路径。
func (n *processNode) running() bool {
	return n.cmd != nil && n.cmd.Process != nil && n.cmd.ProcessState == nil
}

// stop 用 SIGKILL 杀掉整个进程组并回收子进程。
// main 没有派生其他子进程，但 Setpgid 仍然有价值：如果将来 main 启动
// 辅助进程，组杀可以避免测试结束后留下孤儿。
func (n *processNode) stop() {
	if !n.running() {
		return
	}
	pid := n.cmd.Process.Pid
	if err := syscall.Kill(-pid, syscall.SIGKILL); err != nil {
		// 进程组可能已经因为异常退出而消失；再尝试杀单个进程。
		_ = n.cmd.Process.Kill()
	}
	_ = n.cmd.Wait()
	if n.cmd.ProcessState != nil {
		// ProcessState.String() 会给出 "signal: killed" / "exit status 1" 等，
		// 失败现场里可以直接看出进程是崩溃还是启动失败。
		n.exit = n.cmd.ProcessState.String()
	}
}

// put 通过当前节点的 gRPC 入口写一个 key。
// readClient 不带转发标记，因此写请求落到 Follower 时会由服务端转发给
// Leader，正好覆盖真实部署里客户端只连一个地址的路径。
func (n *processNode) put(key, value string) error {
	ctx, cancel := context.WithTimeout(context.Background(), processApplyBudget)
	defer cancel()
	return n.readClient.Put(ctx, key, value, 0)
}

// processCluster 管理三个真实进程、动态端口与失败现场。
type processCluster struct {
	t *testing.T

	binPath  string
	workDir  string
	dataRoot string
	ids      []uint64
	nodes    map[uint64]*processNode

	peersArg     string
	grpcPeersArg string

	artifacts *artifactStore
	seed      int64

	probeSeq  atomic.Uint64
	closeOnce sync.Once
}

// newProcessCluster 编译二进制、预留端口并启动所有节点。
//
// 端口通过 127.0.0.1:0 动态获取。Linux 的临时端口范围不会落到 8001/10001
// 这些默认端口，因此重启时“不传地址”如果失败，测试一定会发现——节点会去
// 监听默认端口，而不是原来的动态地址。
func newProcessCluster(t *testing.T, ids ...uint64) *processCluster {
	t.Helper()

	slices.Sort(ids)
	artifacts := newArtifactStore(t)
	c := &processCluster{
		t:         t,
		workDir:   artifacts.dir,
		dataRoot:  artifacts.dataDir,
		ids:       append([]uint64(nil), ids...),
		nodes:     make(map[uint64]*processNode, len(ids)),
		artifacts: artifacts,
		seed:      activeTestSeed(),
	}
	t.Cleanup(c.finish)

	c.binPath = buildProcessBinary(t, c.workDir)

	ports, err := reserveProcessPorts(len(ids) * 2)
	if err != nil {
		t.Fatalf("预留真实进程端口失败: %v", err)
	}
	for i, id := range ids {
		c.nodes[id] = &processNode{
			id:       id,
			raftAddr: ports[2*i],
			grpcAddr: ports[2*i+1],
		}
	}

	c.peersArg = c.peerMapArg(false)
	c.grpcPeersArg = c.peerMapArg(true)

	// 客户端在节点启动前创建是安全的：grpc.NewClient 是惰性的，第一次 RPC
	// 才建立连接。单节点客户端配合 MaxAttempts(1)，避免 SDK 自动换节点导致
	// “我到底读的是哪个节点”变得不可控。
	for _, id := range ids {
		n := c.nodes[id]
		n.readClient = mustNewProcessClient(t, n.grpcAddr, 5*time.Second, false)
		n.probeClient = mustNewProcessClient(t, n.grpcAddr, 1500*time.Millisecond, true)
	}

	t.Logf("真实进程集群: nodes=%v data=%s", c.ids, c.dataRoot)
	for _, id := range ids {
		c.start(c.nodes[id], true)
	}
	return c
}

// buildProcessBinary 在仓库根目录编译真实二进制。
// 测试进程的工作目录是 test/integration，因此需要向上找到 go.mod。
func buildProcessBinary(t *testing.T, dir string) string {
	t.Helper()

	root := repoRoot(t)
	bin := filepath.Join(dir, "mini-etcd")
	cmd := exec.Command("go", "build", "-o", bin, "./cmd/mini-etcd")
	cmd.Dir = root
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("编译 mini-etcd 失败: %v\n%s", err, out)
	}
	return bin
}

// repoRoot 从测试工作目录向上查找 go.mod。
func repoRoot(t *testing.T) string {
	t.Helper()

	dir, err := os.Getwd()
	if err != nil {
		t.Fatalf("获取工作目录: %v", err)
	}
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			t.Fatalf("从 %s 向上没有找到 go.mod", dir)
		}
		dir = parent
	}
}

// reserveProcessPorts 同时打开 n 个 127.0.0.1:0 监听器，拿到互不重复的端口
// 后全部关闭。保留监听器直到关闭的窗口只覆盖构造配置的几毫秒；相比逐个
// 关闭再监听，能避免三个节点的地址在配置阶段互相冲突。
func reserveProcessPorts(n int) ([]string, error) {
	listeners := make([]net.Listener, 0, n)
	addrs := make([]string, 0, n)
	for range n {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			for _, opened := range listeners {
				_ = opened.Close()
			}
			return nil, err
		}
		listeners = append(listeners, ln)
		addrs = append(addrs, ln.Addr().String())
	}
	for _, ln := range listeners {
		_ = ln.Close()
	}
	return addrs, nil
}

// peerMapArg 按节点 ID 生成 main 的 -peers / -grpc-peers 参数。
func (c *processCluster) peerMapArg(grpc bool) string {
	var b strings.Builder
	for i, id := range c.ids {
		if i > 0 {
			b.WriteByte(',')
		}
		addr := c.nodes[id].raftAddr
		if grpc {
			addr = c.nodes[id].grpcAddr
		}
		fmt.Fprintf(&b, "%d=%s", id, addr)
	}
	return b.String()
}

// mustNewProcessClient 为单个节点创建客户端。
// forwarded=true 时注入禁止二次转发的请求头，用于 Leader 探测。
func mustNewProcessClient(t *testing.T, addr string, timeout time.Duration, forwarded bool) *client.Client {
	t.Helper()

	opts := []client.Option{
		client.WithInsecure(),
		client.WithCallTimeout(timeout),
		client.WithMaxAttempts(1),
	}
	if forwarded {
		opts = append(opts, client.WithUnaryInterceptor(forwardedHeaderInterceptor()))
	}
	c, err := client.New([]string{addr}, opts...)
	if err != nil {
		t.Fatalf("创建节点客户端 %s: %v", addr, err)
	}
	return c
}

// forwardedHeaderInterceptor 给写请求打上“已经转发过”的标记。
// 服务端只在写路径读取这个标记；读请求不受影响，因此同一个客户端
// 也可以安全地用于本地读。
func forwardedHeaderInterceptor() grpc.UnaryClientInterceptor {
	return func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn,
		invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		ctx = metadata.AppendToOutgoingContext(ctx, processForwardedKey, "1")
		return invoker(ctx, method, req, reply, cc, opts...)
	}
}

// startArgs 构造子进程参数。
//
// fullTopology=true（首次启动）时显式给出自己的地址和完整成员表；
// fullTopology=false（同目录重启）时只给 -id、-data-dir 和空 TLS 参数，
// 让 main 完全依赖状态机里的成员表恢复 Raft/gRPC 地址。这正是成员表
// 恢复能力的验收点：命令行里没有任何动态端口。
func (c *processCluster) startArgs(n *processNode, fullTopology bool) []string {
	args := []string{
		"-id", strconv.FormatUint(n.id, 10),
		"-data-dir", c.dataRoot,
		// 真实进程测试不需要 TLS：三个路径都为空时服务端使用明文。
		"-cert-file=",
		"-key-file=",
		"-ca-file=",
	}
	if fullTopology {
		args = append(args,
			"-raft-addr", n.raftAddr,
			"-grpc-addr", n.grpcAddr,
			"-peers", c.peersArg,
			"-grpc-peers", c.grpcPeersArg,
		)
	}
	return args
}

// start 启动一个节点进程。
// stdout/stderr 都写入节点自己的日志文件，失败时保留下来作为现场。
func (c *processCluster) start(n *processNode, fullTopology bool) {
	c.t.Helper()

	if n.running() {
		c.t.Fatalf("node %d 仍在运行，不能重复启动", n.id)
	}
	n.starts++
	name := fmt.Sprintf("node-%d.log", n.id)
	if n.starts > 1 {
		name = fmt.Sprintf("node-%d-restart-%d.log", n.id, n.starts)
	}
	logPath := filepath.Join(c.artifacts.dir, name)
	f, err := os.OpenFile(logPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		c.t.Fatalf("创建 node %d 日志 %s: %v", n.id, logPath, err)
	}

	args := c.startArgs(n, fullTopology)
	cmd := exec.Command(c.binPath, args...)
	cmd.Dir = c.workDir
	cmd.Stdout = f
	cmd.Stderr = f
	// 单独进程组，收尾时可以 SIGKILL 整组，避免辅助进程残留。
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}

	if err := cmd.Start(); err != nil {
		_ = f.Close()
		c.t.Fatalf("启动 node %d 失败: %v（日志 %s）", n.id, err, logPath)
	}
	// 子进程已经继承 fd，父进程可以关闭自己的句柄。
	_ = f.Close()

	n.cmd = cmd
	n.logPath = logPath
	c.t.Logf("启动 node %d pid=%d raft=%s grpc=%s fullTopology=%v log=%s",
		n.id, cmd.Process.Pid, n.raftAddr, n.grpcAddr, fullTopology, logPath)
}

// restart 在同一个数据目录上重启一个已经停止的节点。
// 重启只传 -id 和 -data-dir，不传任何地址或 peers 参数。
func (c *processCluster) restart(id uint64) {
	c.t.Helper()

	n := c.node(id)
	if n.running() {
		c.t.Fatalf("node %d 仍在运行，不能重启", id)
	}
	c.start(n, false)
}

// kill 用 SIGKILL 模拟进程崩溃。
func (c *processCluster) kill(id uint64) {
	c.t.Helper()

	n := c.node(id)
	if !n.running() {
		c.t.Fatalf("node %d 已经停止，不能重复 SIGKILL", id)
	}
	pid := n.cmd.Process.Pid
	n.stop()
	c.t.Logf("已 SIGKILL node %d pid=%d，退出状态: %s", id, pid, n.exit)
}

// node 返回节点，不存在时直接失败。
func (c *processCluster) node(id uint64) *processNode {
	c.t.Helper()
	n := c.nodes[id]
	if n == nil {
		c.t.Fatalf("node %d 不存在", id)
	}
	return n
}

// activeIDs 返回仍在运行的节点，保持 c.ids 的稳定顺序。
func (c *processCluster) activeIDs() []uint64 {
	out := make([]uint64, 0, len(c.ids))
	for _, id := range c.ids {
		if n := c.nodes[id]; n != nil && n.running() {
			out = append(out, id)
		}
	}
	return out
}

// firstFollower 返回一个非 Leader 的存活节点，用于验证服务端转发路径。
func (c *processCluster) firstFollower(leaderID uint64) *processNode {
	c.t.Helper()
	for _, id := range c.activeIDs() {
		if id != leaderID {
			return c.nodes[id]
		}
	}
	c.t.Fatal("没有可用的 Follower")
	return nil
}

// waitLeaderAmong 轮询指定节点，直到它们中的某一个稳定地表现为 Leader。
func (c *processCluster) waitLeaderAmong(ids []uint64, timeout time.Duration) *processNode {
	c.t.Helper()
	if len(ids) == 0 {
		c.t.Fatal("waitLeaderAmong: 没有可检查的节点")
	}

	deadline := time.Now().Add(timeout)
	var candidate uint64
	var stableSince time.Time

	for {
		now := time.Now()
		leaderID, ok := c.probeLeaderAmong(ids)
		if ok {
			if candidate != leaderID {
				candidate = leaderID
				stableSince = now
			} else if now.Sub(stableSince) >= processStableWindow {
				return c.node(candidate)
			}
		} else {
			candidate = 0
			stableSince = time.Time{}
		}

		if now.After(deadline) {
			c.t.Fatalf("节点 %v 没有在 %s 内选出稳定 Leader；当前状态:\n%s",
				ids, timeout, c.statusSummary())
		}
		time.Sleep(processPollInterval)
	}
}

// probeLeaderAmong 依次用带转发标记的写请求探测每个节点。
//
// 服务端收到带标记的请求但自己不是 Leader 时会返回 Unavailable，因此
// 只有真正的 Leader 能让 Put 成功；不会出现“两个节点都转发给对方”的假象。
func (c *processCluster) probeLeaderAmong(ids []uint64) (uint64, bool) {
	for _, id := range ids {
		n := c.nodes[id]
		if n == nil || !n.running() {
			continue
		}
		ctx, cancel := context.WithTimeout(context.Background(), 1500*time.Millisecond)
		key := fmt.Sprintf("__process/leader-probe/%d", c.probeSeq.Add(1))
		err := n.probeClient.Put(ctx, key, "1", 0)
		cancel()
		if err == nil {
			return id, true
		}
	}
	return 0, false
}

// waitAllReadable 等所有指定节点的 gRPC 和 ReadIndex 都可用。
// 读一个不存在的 key 也会先经过 readBarrier，因此它既能判断 gRPC 是否
// 监听，也能判断节点是否已经知道 Leader 并能完成一次线性一致读。
func (c *processCluster) waitAllReadable(ids []uint64, timeout time.Duration) {
	c.t.Helper()

	deadline := time.Now().Add(timeout)
	for {
		all := true
		for _, id := range ids {
			n := c.nodes[id]
			if n == nil || !n.running() {
				all = false
				break
			}
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			_, err := n.readClient.Get(ctx, "__process/readiness")
			cancel()
			if err != nil {
				all = false
				break
			}
		}
		if all {
			return
		}
		if time.Now().After(deadline) {
			c.t.Fatalf("节点 %v 没有在 %s 内就绪；当前状态:\n%s",
				ids, timeout, c.statusSummary())
		}
		time.Sleep(processPollInterval)
	}
}

// waitNodeValue 轮询单个节点，直到它读到期望值。
// 重启后的节点可能先通过 ReadIndex 追上 Leader，再返回数据；不能只读一次。
func (c *processCluster) waitNodeValue(id uint64, key, want string, timeout time.Duration) {
	c.t.Helper()

	n := c.node(id)
	deadline := time.Now().Add(timeout)
	var lastValue string
	var lastErr error
	for {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		lastValue, lastErr = n.readClient.Get(ctx, key)
		cancel()
		if lastErr == nil && lastValue == want {
			return
		}
		if time.Now().After(deadline) {
			c.t.Fatalf("node %d 没有在 %s 内读到 %s=%q（最近值 %q，错误 %v）；当前状态:\n%s",
				id, timeout, key, want, lastValue, lastErr, c.statusSummary())
		}
		time.Sleep(processPollInterval)
	}
}

// waitAllValues 对所有指定节点做 value 断言。
func (c *processCluster) waitAllValues(ids []uint64, key, want string, timeout time.Duration) {
	c.t.Helper()
	for _, id := range ids {
		c.waitNodeValue(id, key, want, timeout)
	}
}

// statusSummary 是超时/失败时的现场摘要，包含每个进程的地址、启动次数和日志路径。
func (c *processCluster) statusSummary() string {
	var b strings.Builder
	for _, id := range c.ids {
		n := c.nodes[id]
		if n == nil {
			fmt.Fprintf(&b, "node %d: not created\n", id)
			continue
		}
		state := "stopped"
		if n.running() {
			state = "running"
		}
		fmt.Fprintf(&b, "node %d: %s raft=%s grpc=%s starts=%d log=%s\n",
			id, state, n.raftAddr, n.grpcAddr, n.starts, n.logPath)
	}
	return b.String()
}

// close 停止所有仍运行的进程并关闭客户端。
func (c *processCluster) close() {
	c.closeOnce.Do(func() {
		for _, id := range c.ids {
			if n := c.nodes[id]; n != nil {
				n.stop()
			}
		}
		for _, id := range c.ids {
			n := c.nodes[id]
			if n == nil {
				continue
			}
			if n.readClient != nil {
				_ = n.readClient.Close()
			}
			if n.probeClient != nil {
				_ = n.probeClient.Close()
			}
		}
	})
}

// processArtifact 是 processes.json 的单个节点记录。
type processArtifact struct {
	ID       uint64 `json:"id"`
	RaftAddr string `json:"raft_addr"`
	GRPCAddr string `json:"grpc_addr"`
	PID      int    `json:"pid,omitempty"`
	Running  bool   `json:"running"`
	Starts   int    `json:"starts"`
	Exit     string `json:"exit,omitempty"`
	Log      string `json:"log"`
}

// processStatusArtifact 是真实进程测试的 status.json 替代品。
// 字段保持扁平，失败时用 jq 就能看到每个节点是否还在、日志在哪。
type processStatusArtifact struct {
	Test     string            `json:"test"`
	Seed     int64             `json:"seed"`
	Reason   string            `json:"reason"`
	Captured string            `json:"captured_at"`
	Nodes    []processArtifact `json:"nodes"`
}

// dumpArtifacts 在杀进程前抓取现场。
// 进程日志已经在运行期间持续写入 node-*.log；这里补充进程状态和元信息。
func (c *processCluster) dumpArtifacts(reason string) {
	t := c.t
	t.Helper()

	now := time.Now()
	meta := metaArtifact{
		Test:      t.Name(),
		Seed:      c.seed,
		Rerun:     processRerunCommand(t.Name(), c.seed),
		StartedAt: c.artifacts.started.Format(time.RFC3339Nano),
		FailedAt:  now.Format(time.RFC3339Nano),
		GoVersion: runtime.Version(),
		GOOS:      runtime.GOOS,
		GOARCH:    runtime.GOARCH,
		DataDir:   c.dataRoot,
		Reason:    reason,
	}

	status := processStatusArtifact{
		Test:     t.Name(),
		Seed:     c.seed,
		Reason:   reason,
		Captured: now.Format(time.RFC3339Nano),
		Nodes:    make([]processArtifact, 0, len(c.ids)),
	}
	for _, id := range c.ids {
		n := c.nodes[id]
		if n == nil {
			status.Nodes = append(status.Nodes, processArtifact{ID: id})
			continue
		}
		p := processArtifact{
			ID:       id,
			RaftAddr: n.raftAddr,
			GRPCAddr: n.grpcAddr,
			Running:  n.running(),
			Starts:   n.starts,
			Log:      n.logPath,
		}
		if n.cmd != nil && n.cmd.Process != nil {
			p.PID = n.cmd.Process.Pid
		}
		if n.cmd != nil && n.cmd.ProcessState != nil {
			p.Exit = n.cmd.ProcessState.String()
		} else {
			p.Exit = n.exit
		}
		status.Nodes = append(status.Nodes, p)
	}

	writeJSON := func(name string, v any) {
		path := filepath.Join(c.artifacts.dir, name)
		data, err := json.MarshalIndent(v, "", "  ")
		if err != nil {
			t.Logf("真实进程现场 %s 序列化失败: %v", name, err)
			return
		}
		if err := os.WriteFile(path, append(data, '\n'), 0o644); err != nil {
			t.Logf("真实进程现场 %s 写入失败: %v", name, err)
		}
	}
	writeJSON("meta.json", meta)
	writeJSON("processes.json", status)
}

// processRerunCommand 生成可直接复制的重跑命令。
// 必须带 -tags=process，否则这个文件不会被编译，-run 会匹配到零个测试。
func processRerunCommand(testName string, seed int64) string {
	return "go test -race -tags=process -count=1 -timeout 3m -v " +
		"-run '^" + testName + "$' ./test/integration/ -seed " + strconv.FormatInt(seed, 10)
}

// finish 与进程内 harness 保持同样的现场策略：
// 失败保留日志、processes.json 和节点数据目录；成功默认清理。
func (c *processCluster) finish() {
	failed := c.t.Failed()
	if failed {
		c.dumpArtifacts("真实进程崩溃恢复测试失败，抓取最终状态")
	}

	c.close()
	c.artifacts.restoreLog()

	if failed {
		c.t.Logf("真实进程现场已保存: %s", c.artifacts.dir)
		c.t.Logf("重跑命令: %s", processRerunCommand(c.t.Name(), c.seed))
		return
	}
	if keepOnSuccess() {
		c.t.Logf("测试通过，按要求保留真实进程现场: %s", c.artifacts.dir)
		return
	}
	if err := os.RemoveAll(c.artifacts.dir); err != nil {
		c.t.Logf("清理真实进程现场 %s 失败: %v", c.artifacts.dir, err)
	}
}
