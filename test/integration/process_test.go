//go:build process

package integration

// 真实进程崩溃恢复场景。
//
// 场景：
//  1. 启动三个真实 mini-etcd 二进制，通过 gRPC 找到 Leader；
//  2. 从一个 Follower 写入若干 key（顺带覆盖服务端 Follower -> Leader gRPC 转发），
//     并确认三个节点都能线性一致地读到；
//  3. 对 Leader 发 SIGKILL 模拟掉电崩溃；
//  4. 剩余两个节点选出新 Leader，确认已确认写仍然存在；
//  5. 用同一个 data-dir 重启旧 Leader，但只给 -id 和 -data-dir，
//     不传任何 raft/gRPC/peers 参数，完全依赖状态机里的成员表恢复监听地址；
//  6. 从重启后的旧 Leader 读回崩溃前的写入（D-01），再让它作为客户端
//     把新写入转发给当前 Leader，确认它已经重新加入复制组（成员表恢复）。
//
// 这不是“停进程再正常重启”的进程内模拟：SIGKILL 不会执行任何 defer、
// Close 或 fsync，验证的是 WAL/bbolt 在真实崩溃后的恢复路径。

import "testing"

// TestProcessLeaderCrashRecovery 验证 D-01 与成员表恢复。
func TestProcessLeaderCrashRecovery(t *testing.T) {
	c := newProcessCluster(t, 1, 2, 3)

	leader := c.waitLeaderAmong(c.ids, processElectionBudget)
	t.Logf("初始 Leader: node %d", leader.id)
	c.waitAllReadable(c.ids, processReadyBudget)
	t.Logf("三个节点的 gRPC 和 ReadIndex 均已就绪")

	// 从一个非 Leader 节点写，确保写请求真的经过服务端的 Follower -> Leader
	// 转发路径；如果只写 Leader，就少覆盖一层真实部署里最常见的入口。
	writer := c.firstFollower(leader.id)
	t.Logf("通过 Follower node %d 写入已确认数据", writer.id)

	confirmed := []struct {
		key   string
		value string
	}{
		{key: "process/confirmed/alpha", value: "alpha-value"},
		{key: "process/confirmed/beta", value: "beta-value"},
		{key: "process/confirmed/gamma", value: "gamma-value"},
	}
	for _, kv := range confirmed {
		if err := writer.put(kv.key, kv.value); err != nil {
			t.Fatalf("写入 %s=%q 失败: %v", kv.key, kv.value, err)
		}
	}
	// 写成功只代表 Leader 本地 Apply 完成；再让三个节点各读一次，确认
	// 这条已提交日志已经复制到多数派并且每个节点都能完成 ReadIndex。
	for _, kv := range confirmed {
		c.waitAllValues(c.ids, kv.key, kv.value, processApplyBudget)
	}
	t.Logf("崩溃前 %d 条写入在 3 个节点上均可读", len(confirmed))

	// SIGKILL Leader
	oldLeaderID := leader.id
	c.kill(oldLeaderID)

	// 只剩两个节点，仍然满足 3 节点集群的多数派。新 Leader 必须从这两个
	// 节点里选出来；探测请求按 (node, 请求) 独立，不会因为旧 Leader 的
	// 连接缓存而复用失败节点。
	survivors := c.activeIDs()
	newLeader := c.waitLeaderAmong(survivors, processElectionBudget)
	t.Logf("SIGKILL node %d 后，新 Leader 为 node %d", oldLeaderID, newLeader.id)

	// 先确认新 Leader 自己还持有这些已确认写。旧 Leader 已经不在，
	// 这里读的是多数派中最新选出的 Leader，证明 Raft 日志没有丢。
	for _, kv := range confirmed {
		c.waitNodeValue(newLeader.id, kv.key, kv.value, processApplyBudget)
	}
	t.Logf("新 Leader node %d 仍能读到崩溃前的全部写入", newLeader.id)

	// 同目录重启旧 Leader。startArgs(false) 只传 -id、-data-dir 和空 TLS
	// 参数：动态分配的 raft/gRPC 地址完全来自状态机成员表。
	c.restart(oldLeaderID)
	t.Logf("已用相同 data-dir 重启 node %d（未传 peers/地址参数）", oldLeaderID)

	c.waitAllReadable([]uint64{oldLeaderID}, processRestartBudget)
	for _, kv := range confirmed {
		c.waitNodeValue(oldLeaderID, kv.key, kv.value, processRestartBudget)
	}
	t.Logf("D-01 通过：重启后的 node %d 能读回崩溃前的全部已确认写", oldLeaderID)

	// 成员表恢复的更强断言：让重启后的旧 Leader 作为客户端，把一条新写入
	// 转发给当前 Leader。如果它没有从状态机恢复出 Leader 的 gRPC 地址，
	// 这里会返回 Unavailable；如果它没有恢复 Raft 地址，后续读取也追不上。
	postKey := "process/after-restart"
	postValue := "recovered-after-restart"
	if err := c.node(oldLeaderID).put(postKey, postValue); err != nil {
		t.Fatalf("重启后的 node %d 无法转发新写入: %v", oldLeaderID, err)
	}
	c.waitAllValues(c.activeIDs(), postKey, postValue, processApplyBudget)
	t.Logf("成员表恢复通过：node %d 已重新加入复制组并能转发新写入", oldLeaderID)
}
