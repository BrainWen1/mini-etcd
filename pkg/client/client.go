package client

import (
	"context"
	"errors"
	"fmt"
	"log"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	etcdpb "mini-etcd/api/proto"
)

// ErrClientClosed 表示 Client 已经被 Close，不能继续发起新请求。
var ErrClientClosed = errors.New("client: client is closed")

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

// New 初始化 SDK，传入集群的所有节点地址。
//
// 地址格式遵循 gRPC 的 target 语法（例如 "127.0.0.1:2379"）。这里只创建
// ClientConn，不会真正建立 TCP 连接；首次 RPC 时才惰性连接。
func New(addrs []string) (*Client, error) {
	// 空地址列表会让后面所有 nextXxxClient 的 c.kvClients[c.rrIndex]
	// 直接下标越界 panic，必须在入口拦住。
	if len(addrs) == 0 {
		return nil, errors.New("client: at least one node address is required")
	}

	c := &Client{}
	for _, addr := range addrs {
		if addr == "" {
			_ = c.closeConns()
			return nil, errors.New("client: node address must not be empty")
		}

		// NewClient 返回的 *grpc.ClientConn 是一个连接池，内部维护了多个 TCP
		// 连接，由 gRPC 自动管理；并且首次调用 RPC 时才真正建立连接，这里不会阻塞。
		conn, err := grpc.NewClient(addr,
			grpc.WithTransportCredentials(insecure.NewCredentials()), // 不使用 TLS
		)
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
// 只重试 codes.Unavailable。它表示请求很可能没有在服务端执行：节点宕机、
// 还没有选出 Leader、Follower 转发失败等，换一个节点重试是安全的。
//
// 刻意不重试 codes.DeadlineExceeded：
//  1. 调用方通常用同一个 ctx 做所有重试，ctx 一旦超时，后续尝试会立刻失败，
//     重试没有任何意义；
//  2. 超时是"结果未知"（ambiguous）：请求可能已经在服务端提交成功，只是响应
//     丢了。对非幂等写（尤其是 Txn）自动重试可能导致重复执行。
//
// 其他错误（参数错误、NotFound、Internal 等）重试也不会改变结果。
func (c *Client) judgeIfRetry(err error) bool {
	if err == nil {
		return false
	}
	st, ok := status.FromError(err)
	if !ok {
		return false
	}
	return st.Code() == codes.Unavailable
}
