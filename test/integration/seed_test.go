package integration

// 故障场景的种子入口。
//
// 为什么需要它：
//   - 带随机选择的故障测试（受害者节点、写入条数等）必须能“固定种子复现”；
//   - 失败现场里的 meta.json 和终端提示要记录同一个种子；
//   - 默认不指定 -seed 时用当前时间生成，跑完会打印出来，复制即可复现。
//
// 用法（-seed 必须放在包路径之后）：
//
//	go test -race -count=1 -v -run '^TestScenarioSeededFaultQuiesce$' \
//	    ./test/integration/ -seed 12345
//
// 注意：自定义 flag 只有在 go test 解析参数后才可用；本包没有 TestMain，
// 所以在这里用包级变量注册，testing 会负责 Parse。

import (
	"flag"
	"strconv"
	"sync"
	"time"
)

// seedFlag 是命令行传入的固定种子；0 表示“本次运行随机生成”。
var seedFlag = flag.Int64("seed", 0,
	"故障场景随机种子；0 表示运行时生成，失败输出里会打印实际值")

var (
	resolvedSeedOnce sync.Once
	resolvedSeed     int64
)

// activeTestSeed 返回本次测试进程使用的种子。
//
// 同一个进程里的所有测试共享一个种子：这样一条失败的 go test 命令，
// 打印出来的 seed 和重跑命令一定指向同一条随机序列。测试内部的随机选择
// 各自创建 rand.Rand，避免不同测试互相消耗随机数导致无法复现。
func activeTestSeed() int64 {
	resolvedSeedOnce.Do(func() {
		resolvedSeed = *seedFlag
		if resolvedSeed == 0 {
			resolvedSeed = time.Now().UnixNano()
		}
	})
	return resolvedSeed
}

// rerunCommand 生成一条可复制的重跑命令。
//
// -count=1 禁用 go test 缓存；-v 保留 quiesce/断言日志。
// 测试名用 ^...$ 精确锚定，避免 -run 前缀误匹配其他用例。
//
// 注意包的顺序：-seed 是本包自定义的测试二进制 flag，必须放在包路径之后。
// `go test -seed=... ./test/integration/` 会被 go 命令当成“没有包路径”，
// 在仓库根目录报 “no Go files”，所以这里固定写成
// `go test ... ./test/integration/ -seed N`。
func rerunCommand(testName string, seed int64) string {
	return "go test -race -count=1 -v -run '^" + testName + "$' " +
		"./test/integration/ -seed " + strconv.FormatInt(seed, 10)
}
