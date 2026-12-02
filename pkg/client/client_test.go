package client

import (
	"context"
	"crypto/tls"
	"errors"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestNewRejectsEmptyAddresses(t *testing.T) {
	if _, err := New(nil); err == nil {
		t.Fatal("New(nil) 应返回错误")
	}
	if _, err := New([]string{""}); err == nil {
		t.Fatal("New 传入空地址应返回错误")
	}
}

func TestNewRejectsInvalidOptions(t *testing.T) {
	tests := []struct {
		name string
		opt  Option
	}{
		{name: "nil option", opt: nil},
		{name: "zero call timeout", opt: WithCallTimeout(0)},
		{name: "negative call timeout", opt: WithCallTimeout(-time.Second)},
		{name: "zero max attempts", opt: WithMaxAttempts(0)},
		{name: "nil retry policy", opt: WithRetryPolicy(nil)},
		{name: "nil tls config", opt: WithTLSConfig(nil)},
		{name: "nil transport credentials", opt: WithTransportCredentials(nil)},
		{name: "nil dial option", opt: WithDialOptions(nil)},
		{name: "nil unary interceptor", opt: WithUnaryInterceptor(nil)},
		{name: "nil stream interceptor", opt: WithStreamInterceptor(nil)},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := New([]string{"127.0.0.1:2379"}, tc.opt); err == nil {
				t.Fatal("非法配置应返回错误")
			}
		})
	}
}

func TestNewWithOptions(t *testing.T) {
	// TLS + DialOption（拦截器/keepalive 等都从这里传入）+ 超时 + 重试策略 +
	// 尝试次数，全部组合起来应该能正常创建。
	c, err := New(
		[]string{"127.0.0.1:2379", "127.0.0.1:2380"},
		WithTLSConfig(&tls.Config{MinVersion: tls.VersionTLS12}),
		WithDialOptions(grpc.WithUserAgent("mini-etcd-sdk-test")),
		WithUnaryInterceptor(func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn,
			invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
			return invoker(ctx, method, req, reply, cc, opts...)
		}),
		WithCallTimeout(3*time.Second),
		WithMaxAttempts(1),
		WithRetryPolicy(func(err error) bool { return true }),
	)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() { _ = c.Close() })

	if got := c.attemptCount(2); got != 1 {
		t.Fatalf("attemptCount(2) = %d, want 1", got)
	}
	if got := c.attemptCount(0); got != 0 {
		t.Fatalf("attemptCount(0) = %d, want 0（没有节点可尝试）", got)
	}
}

func TestJudgeIfRetryDefaultPolicy(t *testing.T) {
	c, err := New([]string{"127.0.0.1:2379"})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() { _ = c.Close() })

	if !c.judgeIfRetry(status.Error(codes.Unavailable, "no leader")) {
		t.Fatal("Unavailable 应该可重试")
	}
	if c.judgeIfRetry(status.Error(codes.DeadlineExceeded, "timeout")) {
		t.Fatal("DeadlineExceeded 不应重试：结果未知，重试可能重复执行")
	}
	if c.judgeIfRetry(errors.New("plain error")) {
		t.Fatal("非 status 错误不应重试")
	}
	if c.judgeIfRetry(nil) {
		t.Fatal("nil 错误不应重试")
	}
}

func TestJudgeIfRetryCustomPolicy(t *testing.T) {
	c, err := New([]string{"127.0.0.1:2379"}, WithRetryPolicy(func(err error) bool {
		return status.Code(err) == codes.ResourceExhausted
	}))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() { _ = c.Close() })

	if !c.judgeIfRetry(status.Error(codes.ResourceExhausted, "busy")) {
		t.Fatal("自定义策略应生效")
	}
	if c.judgeIfRetry(status.Error(codes.Unavailable, "no leader")) {
		t.Fatal("自定义策略替换默认策略后，Unavailable 不应再被重试")
	}
}
