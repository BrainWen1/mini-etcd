package client

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"log"
	"os"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	etcdpb "mini-etcd/api/proto"
)

// ErrClientClosed 表示 Client 已经被 Close，不能继续发起新请求。
var ErrClientClosed = errors.New("client: client is closed")

// Option 是 New 的可选配置。
//
// 函数式选项在 New 创建连接之前统一应用，因此 Client 创建完成后所有配置
// 都是只读的，不需要加锁访问。
type Option func(*options) error

// options 是 New 内部使用的配置集合。
type options struct {
	transportCreds credentials.TransportCredentials // 为 nil 时必须显式设置 insecure
	insecure       bool                             // 是否显式启用了明文连接
	dialOptions    []grpc.DialOption                // grpc.DialOption 列表，按顺序依次应用
	callTimeout    time.Duration                    // 单次一元 RPC 的默认超时时间，0 表示不设置
	maxAttempts    int                              // 一次 SDK 调用最多尝试多少个节点，0 表示尝试所有节点
	retryable      func(error) bool                 // 自定义"哪些错误值得换节点重试"，nil 表示使用默认策略
}

// WithTransportCredentials 设置传输层安全凭据，例如 credentials.NewTLS(cfg)
// 或自定义的 mTLS 实现。
//
// 不设置时必须显式调用 WithInsecure 才能使用明文连接；
// 推荐直接用 WithMTLS 连接 mini-etcd 服务端。
func WithTransportCredentials(creds credentials.TransportCredentials) Option {
	return func(o *options) error {
		if creds == nil {
			return errors.New("transport credentials must not be nil")
		}
		o.transportCreds = creds
		return nil
	}
}

// WithTLSConfig 是 WithTransportCredentials 的便捷封装。
func WithTLSConfig(cfg *tls.Config) Option {
	return func(o *options) error {
		if cfg == nil {
			return errors.New("tls config must not be nil")
		}
		o.transportCreds = credentials.NewTLS(cfg)
		return nil
	}
}

// WithMTLS 从 PEM 文件加载客户端证书、私钥和 CA，建立双向 TLS 连接。
//
// 这是连接 mini-etcd 服务端的推荐方式：服务端默认要求客户端证书，
// 明文连接会在首次 RPC 时握手失败。测试证书由 generate_certs.sh 生成。
//
// 证书 SAN 必须覆盖实际拨号使用的主机名或 IP。用局域网 IP 直连另一台
// 机器时，证书里要有该 IP，否则会得到
// "x509: certificate is valid for ..., not <ip>"。
func WithMTLS(certFile, keyFile, caFile string) Option {
	return func(o *options) error {
		if certFile == "" || keyFile == "" || caFile == "" {
			return errors.New("mtls: certFile, keyFile and caFile are all required")
		}

		cert, err := tls.LoadX509KeyPair(certFile, keyFile)
		if err != nil {
			return fmt.Errorf("mtls: load client certificate: %w", err)
		}
		caPEM, err := os.ReadFile(caFile)
		if err != nil {
			return fmt.Errorf("mtls: read CA file: %w", err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(caPEM) {
			return fmt.Errorf("mtls: no PEM certificate found in %s", caFile)
		}

		o.transportCreds = credentials.NewTLS(&tls.Config{
			Certificates: []tls.Certificate{cert},
			RootCAs:      pool,
			// ServerName 留空：gRPC 会自动使用拨号 target 的 host 作为
			// 校验名，这样 127.0.0.1、minietcd-1、局域网 IP 都按各自的
			// 拨号地址核对 SAN，不需要调用方手工填写。
			MinVersion: tls.VersionTLS12,
		})
		return nil
	}
}

// WithInsecure 显式启用明文连接。
//
// New 默认要求 TLS：没有配置任何凭据时会直接返回错误，避免把客户端
// 悄悄连到明文端口上。只有本地调试、bufconn 测试或完全受信的网络才
// 应该使用本选项。
func WithInsecure() Option {
	return func(o *options) error {
		o.insecure = true
		return nil
	}
}

// WithDialOptions 追加原生 grpc.DialOption，用于拦截器、keepalive、
// 负载均衡策略等本 SDK 没有单独封装的配置。
//
// 这些选项会排在 SDK 生成的默认选项之后，因此可以覆盖默认值；
// 如果同时用 WithTransportCredentials 和这里传入凭据，以这里为准。
func WithDialOptions(opts ...grpc.DialOption) Option {
	return func(o *options) error {
		for i, opt := range opts {
			if opt == nil {
				return fmt.Errorf("dial option %d must not be nil", i)
			}
		}
		o.dialOptions = append(o.dialOptions, opts...)
		return nil
	}
}

// WithUnaryInterceptor 追加一元 RPC 拦截器（可以传入多个）。
//
// 使用 grpc.WithChainUnaryInterceptor 而不是 WithUnaryInterceptor，
// 这样多次调用、或与 WithDialOptions 里的拦截器可以叠加而不是互相覆盖。
func WithUnaryInterceptor(interceptors ...grpc.UnaryClientInterceptor) Option {
	return func(o *options) error {
		for i, interceptor := range interceptors {
			if interceptor == nil {
				return fmt.Errorf("unary interceptor %d must not be nil", i)
			}
		}
		o.dialOptions = append(o.dialOptions, grpc.WithChainUnaryInterceptor(interceptors...))
		return nil
	}
}

// WithStreamInterceptor 追加流式 RPC 拦截器（Watch/LeaseKeepAlive 等）。
func WithStreamInterceptor(interceptors ...grpc.StreamClientInterceptor) Option {
	return func(o *options) error {
		for i, interceptor := range interceptors {
			if interceptor == nil {
				return fmt.Errorf("stream interceptor %d must not be nil", i)
			}
		}
		o.dialOptions = append(o.dialOptions, grpc.WithChainStreamInterceptor(interceptors...))
		return nil
	}
}

// WithCallTimeout 设置单次一元 RPC 的默认超时时间。
//
// 只在调用方传入的 ctx 没有 deadline 时生效：调用方显式设置的超时优先级更高。
// Watch 等流式 RPC 不受影响。
func WithCallTimeout(timeout time.Duration) Option {
	return func(o *options) error {
		if timeout <= 0 {
			return fmt.Errorf("call timeout must be positive, got %s", timeout)
		}
		o.callTimeout = timeout
		return nil
	}
}

// WithMaxAttempts 设置一次 SDK 调用最多尝试多少个节点。
//
// 默认（不设置）会把节点列表里的每个节点都尝试一次。
// 无论设置多少，都只会在 judgeIfRetry 判定错误可重试时才会换节点。
func WithMaxAttempts(n int) Option {
	return func(o *options) error {
		if n <= 0 {
			return fmt.Errorf("max attempts must be positive, got %d", n)
		}
		o.maxAttempts = n
		return nil
	}
}

// WithRetryPolicy 自定义"哪些错误值得换节点重试"。
//
// 默认只重试 codes.Unavailable。自定义策略要谨慎：把非幂等写请求的
// 超时类错误（DeadlineExceeded）当作可重试，可能导致请求被重复执行。
// 服务端会按客户端请求 ID 做幂等去重，但自定义策略仍然应该只覆盖
// 确定"请求没有被处理"的错误。
func WithRetryPolicy(retryable func(error) bool) Option {
	return func(o *options) error {
		if retryable == nil {
			return errors.New("retry policy must not be nil")
		}
		o.retryable = retryable
		return nil
	}
}

// defaultRetryable 是默认的重试判定：只重试 codes.Unavailable。
//
// 刻意不重试 codes.DeadlineExceeded：
//  1. 调用方通常用同一个 ctx 做所有重试，ctx 一旦超时，后续尝试会立刻失败；
//  2. 超时是"结果未知"（ambiguous）：请求可能已经在服务端提交成功，只是响应
//     丢了。对非幂等写（尤其是 Txn）自动重试可能导致重复执行。
func defaultRetryable(err error) bool {
	if err == nil {
		return false
	}
	st, ok := status.FromError(err)
	if !ok {
		return false
	}
	return st.Code() == codes.Unavailable
}

// unaryTimeoutInterceptor 给没有 deadline 的调用方 ctx 套一层默认超时。
// 调用方自己设置了 deadline 时不覆盖，避免默认值把更严格的业务超时放宽。
func unaryTimeoutInterceptor(timeout time.Duration) grpc.UnaryClientInterceptor {
	return func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn,
		invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		if _, ok := ctx.Deadline(); ok {
			// 调用方 ctx 已经有 deadline，不覆盖
			// invoker 是 gRPC 内部的调用函数，直接把请求发给服务端
			return invoker(ctx, method, req, reply, cc, opts...)
		}
		// 调用方 ctx 没有 deadline，套一层默认超时，然后再调用 invoker 发请求
		ctx, cancel := context.WithTimeout(ctx, timeout)
		defer cancel()
		return invoker(ctx, method, req, reply, cc, opts...)
	}
}

// Client 是提供给业务方的 SDK 实例。
//
// 设计上客户端只需要拿到集群的节点地址列表，不需要自己感知 Leader：
// 服务端会把写请求转发给 Leader，读请求通过 ReadIndex 在任意节点本地完成。
// 因此 SDK 侧只做按节点轮询 + 对可重试错误换节点重试。
type Client struct {
	mu    sync.RWMutex       // 保护 rrIndex 和 closed
	conns []*grpc.ClientConn // 维护到所有节点的连接池（New 之后不再变化）

	kvClients     []etcdpb.KVClient      // KV RPC 客户端
	watchClients  []etcdpb.WatchClient   // 监听 RPC 客户端
	leaseClients  []etcdpb.LeaseClient   // 租约 RPC 客户端
	clusterClient []etcdpb.ClusterClient // 集群 RPC 客户端

	// 重试配置，New 之后只读，因此访问时不需要加锁。
	maxAttempts int
	retryable   func(error) bool

	rrIndex int // 轮询索引，用于简单的负载均衡

	// mutexMap 记录"当前成功持有锁"的 Mutex，Close 时统一释放。
	// key 是锁的 key，value 是 *Mutex。
	// 只在 Lock 成功之后写入、Unlock 之后删除，因此不会出现
	// Close 去 Unlock 一个从未持锁的 Mutex 的情况。
	mutexMap sync.Map

	closeOnce sync.Once
	closeErr  error
	closed    bool
}

// New 初始化 SDK，传入集群的所有节点地址和可选配置。
//
// 地址格式遵循 gRPC 的 target 语法（例如 "127.0.0.1:2379"）。这里只创建
// ClientConn，不会真正建立 TCP 连接；首次 RPC 时才惰性连接。
//
// 默认要求 TLS：没有通过 WithMTLS、WithTLSConfig 或 WithTransportCredentials
// 提供凭据时返回错误，避免误连明文服务；确实需要明文时用 WithInsecure 显式声明。
func New(addrs []string, opts ...Option) (*Client, error) {
	// 空地址列表会让后面所有 nextXxxClient 的 c.kvClients[c.rrIndex]
	// 直接下标越界 panic，必须在入口拦住。
	if len(addrs) == 0 {
		return nil, errors.New("client: at least one node address is required")
	}

	cfg := options{
		// 先设置默认重试策略，可通过 WithRetryPolicy 覆盖
		retryable: defaultRetryable,
	}
	// 应用用户传入的配置选项，按顺序覆盖默认值
	for i, opt := range opts {
		if opt == nil {
			return nil, fmt.Errorf("client: option %d must not be nil", i)
		}
		if err := opt(&cfg); err != nil {
			return nil, fmt.Errorf("client: apply option %d: %w", i, err)
		}
	}

	if cfg.insecure && cfg.transportCreds != nil {
		return nil, errors.New("client: WithInsecure cannot be combined with TLS credentials")
	}

	// 组装 DialOption。顺序很重要：SDK 的默认值在前，用户通过
	// WithDialOptions 传入的选项在后，用户可以覆盖默认行为。
	dialOptions := make([]grpc.DialOption, 0, len(cfg.dialOptions)+2)
	switch {
	case cfg.transportCreds != nil:
		dialOptions = append(dialOptions, grpc.WithTransportCredentials(cfg.transportCreds))
	case cfg.insecure:
		dialOptions = append(dialOptions, grpc.WithTransportCredentials(insecure.NewCredentials()))
	default:
		return nil, errors.New("client: TLS credentials are required: use WithMTLS, WithTLSConfig or WithTransportCredentials; use WithInsecure only for trusted plaintext networks")
	}
	if cfg.callTimeout > 0 {
		// 用 Chain 而不是 WithUnaryInterceptor，避免覆盖用户传入的拦截器。
		dialOptions = append(dialOptions, grpc.WithChainUnaryInterceptor(unaryTimeoutInterceptor(cfg.callTimeout)))
	}
	dialOptions = append(dialOptions, cfg.dialOptions...)

	c := &Client{
		maxAttempts: cfg.maxAttempts,
		retryable:   cfg.retryable,
	}
	for _, addr := range addrs {
		if addr == "" {
			_ = c.closeConns()
			return nil, errors.New("client: node address must not be empty")
		}

		// NewClient 返回的 *grpc.ClientConn 是一个连接池，内部维护了多个 TCP
		// 连接，由 gRPC 自动管理；并且首次调用 RPC 时才真正建立连接，这里不会阻塞。
		conn, err := grpc.NewClient(addr, dialOptions...)
		if err != nil {
			// 已经建好的连接必须关闭，否则 New 失败时连接就泄漏了。
			_ = c.closeConns()
			return nil, fmt.Errorf("client: create connection to %q: %w", addr, err)
		}
		c.conns = append(c.conns, conn)
		c.kvClients = append(c.kvClients, etcdpb.NewKVClient(conn))
		c.watchClients = append(c.watchClients, etcdpb.NewWatchClient(conn))
		c.leaseClients = append(c.leaseClients, etcdpb.NewLeaseClient(conn))
		c.clusterClient = append(c.clusterClient, etcdpb.NewClusterClient(conn))
	}
	return c, nil
}

// Close 业务方退出时调用：释放仍持有的锁，然后关闭所有连接。
//
// Close 可以重复调用，只有第一次真正执行清理。
func (c *Client) Close() error {
	c.closeOnce.Do(func() {
		// 先置位 closed，阻止新的 Lock 在清理过程中把锁注册进 mutexMap
		// （Lock 在抢锁成功后会再检查一次 closed）。
		c.mu.Lock()
		c.closed = true
		c.mu.Unlock()

		// 释放所有仍然持有的锁，避免业务方退出后锁还被占用到 TTL 过期。
		c.mutexMap.Range(func(key, value any) bool {
			mutex, ok := value.(*Mutex)
			if !ok {
				return true
			}

			// 给释放操作一个短超时，避免网络有问题导致 Close 卡死。
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			err := mutex.Unlock(ctx)
			cancel() // 不能 defer：Range 回调里 defer 会累积到 Close 返回才执行

			if err != nil && !errors.Is(err, ErrLockNotHeld) {
				log.Printf("Warning: failed to release mutex %s during Close: %v", key, err)
			}
			return true // 继续遍历
		})

		c.closeErr = c.closeConns()
	})
	return c.closeErr
}

// closeConns 关闭所有连接，返回第一个关闭错误。
func (c *Client) closeConns() error {
	var firstErr error
	for _, conn := range c.conns {
		if err := conn.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

// isClosed 供 Lock 检查 Client 是否已经关闭。
func (c *Client) isClosed() bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.closed
}

// nextKVClient 返回下一个 KVClient，用于简单的负载均衡。
//
// 注意：rrIndex 由所有服务共用。因为各类 client 切片长度相同，取模结果仍然
// 分散，只是不同服务之间会互相影响轮询相位；对当前"每个节点服务能力相同"
// 的部署模型没有影响。
func (c *Client) nextKVClient() etcdpb.KVClient {
	c.mu.Lock()
	defer c.mu.Unlock()

	client := c.kvClients[c.rrIndex]
	c.rrIndex = (c.rrIndex + 1) % len(c.kvClients)
	return client
}

// nextWatchClient 返回下一个 WatchClient。
func (c *Client) nextWatchClient() etcdpb.WatchClient {
	c.mu.Lock()
	defer c.mu.Unlock()

	client := c.watchClients[c.rrIndex]
	c.rrIndex = (c.rrIndex + 1) % len(c.watchClients)
	return client
}

// nextLeaseClient 返回下一个 LeaseClient。
func (c *Client) nextLeaseClient() etcdpb.LeaseClient {
	c.mu.Lock()
	defer c.mu.Unlock()

	client := c.leaseClients[c.rrIndex]
	c.rrIndex = (c.rrIndex + 1) % len(c.leaseClients)
	return client
}

// nextClusterClient 返回下一个 ClusterClient。
func (c *Client) nextClusterClient() etcdpb.ClusterClient {
	c.mu.Lock()
	defer c.mu.Unlock()

	client := c.clusterClient[c.rrIndex]
	c.rrIndex = (c.rrIndex + 1) % len(c.clusterClient)
	return client
}

// judgeIfRetry 判断一次 RPC 错误是否值得换节点重试。
//
// 默认策略只重试 codes.Unavailable（见 defaultRetryable），可通过
// WithRetryPolicy 覆盖。
func (c *Client) judgeIfRetry(err error) bool {
	if err == nil {
		return false
	}
	return c.retryable(err)
}

// attemptCount 返回一次 SDK 调用最多尝试的节点数。
// 未配置 WithMaxAttempts 时尝试所有节点。
func (c *Client) attemptCount(total int) int {
	if c.maxAttempts > 0 && c.maxAttempts < total {
		return c.maxAttempts
	}
	return total
}
