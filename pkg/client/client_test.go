package client

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestNewRejectsEmptyAddresses(t *testing.T) {
	if _, err := New(nil, WithInsecure()); err == nil {
		t.Fatal("New(nil) 应返回错误")
	}
	if _, err := New([]string{""}, WithInsecure()); err == nil {
		t.Fatal("New 传入空地址应返回错误")
	}
}

func TestNewRequiresTLSByDefault(t *testing.T) {
	if _, err := New([]string{"127.0.0.1:2379"}); err == nil {
		t.Fatal("没有配置凭据时 New 应返回错误，避免误连明文服务")
	}
}

func TestNewRejectsInsecureWithTLS(t *testing.T) {
	if _, err := New([]string{"127.0.0.1:2379"},
		WithInsecure(),
		WithTLSConfig(&tls.Config{MinVersion: tls.VersionTLS12}),
	); err == nil {
		t.Fatal("WithInsecure 与 TLS 凭据同时设置应返回错误")
	}
}

func TestNewWithMTLS(t *testing.T) {
	certFile, keyFile, caFile := writeTestCert(t)

	c, err := New(
		[]string{"127.0.0.1:2379"},
		WithMTLS(certFile, keyFile, caFile),
	)
	if err != nil {
		t.Fatalf("New with mTLS: %v", err)
	}
	t.Cleanup(func() { _ = c.Close() })
}

// writeTestCert 生成一份自签的客户端证书，返回 cert/key/CA 三个文件路径。
// 只验证 WithMTLS 能正确加载 PEM，不涉及真实握手。
func writeTestCert(t *testing.T) (certFile, keyFile, caFile string) {
	t.Helper()

	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate key: %v", err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "mini-etcd-test"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		DNSNames:     []string{"localhost"},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatalf("create certificate: %v", err)
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatalf("marshal key: %v", err)
	}

	dir := t.TempDir()
	certFile = filepath.Join(dir, "client.crt")
	keyFile = filepath.Join(dir, "client.key")
	caFile = filepath.Join(dir, "ca.crt")

	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})
	for path, data := range map[string][]byte{
		certFile: certPEM,
		keyFile:  keyPEM,
		caFile:   certPEM, // 自签证书同时充当 CA
	} {
		if err := os.WriteFile(path, data, 0o600); err != nil {
			t.Fatalf("write %s: %v", path, err)
		}
	}
	return certFile, keyFile, caFile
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
		{name: "mtls empty cert file", opt: WithMTLS("", "node.key", "ca.crt")},
		{name: "mtls empty key file", opt: WithMTLS("node.crt", "", "ca.crt")},
		{name: "mtls empty ca file", opt: WithMTLS("node.crt", "node.key", "")},
		{name: "mtls missing files", opt: WithMTLS("/nonexistent/node.crt", "/nonexistent/node.key", "/nonexistent/ca.crt")},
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
	c, err := New([]string{"127.0.0.1:2379"}, WithInsecure())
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
	c, err := New([]string{"127.0.0.1:2379"}, WithInsecure(), WithRetryPolicy(func(err error) bool {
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
