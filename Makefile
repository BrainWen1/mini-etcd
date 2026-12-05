# mini-etcd 常用开发命令。
#
# 生成 gRPC 代码依赖以下工具（版本需与 go.mod 中的 protobuf/grpc 大致匹配）：
#   go install google.golang.org/protobuf/cmd/protoc-gen-go@v1.36.12
#   go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@v1.6.2

PROTOC      ?= protoc
PROTO_DIR   := api/proto
PROTO_FILES := $(PROTO_DIR)/etcd.proto $(PROTO_DIR)/kv.proto
MODULE      := mini-etcd

# 故障注入与一致性测试的固定参数。
#
# FAULT_SEED 默认写死，保证“一条命令”每次跑的是同一条故障时间线，报告里的
# 种子和耗时才能对比；需要探索其他随机路径时用 `make test-fault FAULT_SEED=0`
# （0 由 harness 在运行时换成时间种子，并打印实际值）。
#
# FAULT_ARTIFACTS 必须是绝对路径：go test 启动的测试进程工作目录是
# test/integration/，相对路径会落到包目录下，CI 反而上传不到。
#
# -tags=fault 预留给以后更重的故障场景；当前场景不依赖构建标签，
# 因此不加标签的 `go test ./...` 也会覆盖它们。
FAULT_SEED      ?= 12345
FAULT_TIMEOUT   ?= 5m
FAULT_ARTIFACTS ?= $(CURDIR)/test_logs/fault-artifacts

# 线性一致性检查的独立预算。
# 完整验收跑 1 万条操作（约 20s，本机 -race）；`go test -short` 时测试内部
# 会降到 1000 条，便于快速回归。
LINEARIZABILITY_TIMEOUT ?= 5m

# 全栈回环测试的独立预算。
# 这组用例启动三套真实 TCP 监听器和 Server，直接调用 HandlePut/Get/Txn/Watch，
# 不启动 gRPC；当前一次完整运行约 2 秒（本机 -race）。
FULLSTACK_TIMEOUT ?= 3m

# 真实进程崩溃恢复测试的独立预算。
# 这组用例会编译并启动 3 个真实二进制，SIGKILL Leader 后再同目录重启；
# 进程启动、选主和日志重放都比进程内测试慢，给 3 分钟上限。
PROCESS_TIMEOUT ?= 3m

.PHONY: proto build test test-fault test-linearizability test-fullstack test-process clean

# 编译 .proto 文件生成 gRPC 代码
# 修改 .proto 后必须重新生成，生成物与 .proto 一起提交。
proto:
	$(PROTOC) -I $(PROTO_DIR) \
		--go_out=. --go_opt=module=$(MODULE) \
		--go-grpc_out=. --go-grpc_opt=module=$(MODULE) \
		$(PROTO_FILES)

# 编译项目代码
build:
	go build ./...

# 运行单元测试
test:
	go test ./...

# 运行故障注入与一致性测试。
#
# 失败时 harness 会保留 <FAULT_ARTIFACTS>/<TestName>-*/ 下的 meta.json、
# status.json、events.log 和各节点数据目录，并打印一条带相同 seed 的重跑命令。
# 成功时自动清理；设置 MINI_ETCD_KEEP_ARTIFACTS=1 可保留成功现场。
test-fault:
	MINI_ETCD_TEST_ARTIFACTS="$(FAULT_ARTIFACTS)" \
	go test -race -tags=fault -count=1 -timeout $(FAULT_TIMEOUT) -v \
		./test/integration/ -seed $(FAULT_SEED)

# 运行客户端历史 + Porcupine 线性一致性检查。
#
# 只跑三个相关用例，避免重跑整个故障场景包：
#   - TestPorcupineKVModelSanity：模型能拒绝非法历史；
#   - TestHistoryUnknownResult：超时记为 unknown，不进入成功历史；
#   - TestLinearizabilityPorcupine：1 万条并发 put/get 的完整成功历史。
#
# 失败时现场同样保存在 test_logs/fault-artifacts/<TestName>-*/，
# 额外包含 history.jsonl、porcupine-history.jsonl；线性化违例还会生成
# porcupine.html，可直接用浏览器打开查看反例。
test-linearizability:
	MINI_ETCD_TEST_ARTIFACTS="$(FAULT_ARTIFACTS)" \
	go test -race -count=1 -timeout $(LINEARIZABILITY_TIMEOUT) -v \
		./test/integration/ \
		-run '^(TestPorcupineKVModelSanity|TestHistoryUnknownResult|TestLinearizabilityPorcupine)$$' \
		-seed $(FAULT_SEED)

# 运行全栈回环测试：明文 TCP + 真 Server，直接调用 HandlePut/Get/Txn/Watch。
#
# 与 test-fault 的区别：
#   - test-fault 的故障场景使用 MemoryNetwork，便于精确注入有向链路故障；
#   - 这里把 Transport 换成真实 TCP，组装完整的 server.Server，覆盖
#     TCP 建连、日志复制、ReadIndex 跨节点读、Watch 分发和 Leader 切换后的重试；
#   - 不启动 gRPC，因此 proto 编解码与 Follower -> Leader 的网络转发不在这组用例内。
#
# 失败时现场同样保存在 test_logs/fault-artifacts/<TestName>-*/，
# 包含 meta.json、status.json、events.log 和各节点 wal/snap/backend 目录。
test-fullstack:
	MINI_ETCD_TEST_ARTIFACTS="$(FAULT_ARTIFACTS)" \
	go test -race -count=1 -timeout $(FULLSTACK_TIMEOUT) -v \
		./test/integration/ \
		-run '^TestFullStack' \
		-seed $(FAULT_SEED)

# 运行真实进程崩溃恢复测试（T4-lite）：3 个二进制 + SIGKILL Leader + 同目录重启。
#
# 使用 process 构建标签隔离：默认的 `go test ./...` 不会编译这组用例，
# 本地开发可以保持快速反馈；CI 里则由独立的 process-crash-recovery job
# 显式执行 `make test-process`，避免这组用例被构建标签“藏起来”而漏跑。
#
# 与进程内 stop 的区别：SIGKILL 不执行任何 defer/Close/fsync，验证的是
# WAL/bbolt 的真实崩溃恢复路径；重启旧 Leader 时只传 -id 和 -data-dir，
# 不传地址/peers，成员地址必须从状态机成员表恢复。
#
# 必须串行运行：metrics 端口按 2112+id 固定，并发启动同 ID 集群会冲突。
# 失败时保留 <FAULT_ARTIFACTS>/<TestName>-*/ 下的 node-*.log、
# processes.json、meta.json 和各节点数据目录。
test-process:
	MINI_ETCD_TEST_ARTIFACTS="$(FAULT_ARTIFACTS)" \
	go test -race -tags=process -count=1 -timeout $(PROCESS_TIMEOUT) -v \
		./test/integration/ \
		-run '^TestProcess' \
		-seed $(FAULT_SEED)

# 清理生成的 gRPC 代码
clean:
	rm -f $(PROTO_DIR)/*.pb.go
