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

.PHONY: proto build test test-fault clean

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

# 清理生成的 gRPC 代码
clean:
	rm -f $(PROTO_DIR)/*.pb.go
