package client

import (
	"context"
	"errors"
	"fmt"

	etcdpb "mini-etcd/api/proto"
)

// ErrLeaseNotFound 表示续租时服务端告知该租约已经过期或被撤销。
//
// 服务端对"续租一个不存在的租约"返回的是一个正常的 RPC 响应
// （succeeded=false），而不是 gRPC 错误；SDK 把它转换成这个哨兵错误，
// 调用方可以用 errors.Is 判断锁/会话是否已经失效。
var ErrLeaseNotFound = errors.New("client: lease not found")

// LeaseGrant 申请一个租约，返回租约 ID。
func (c *Client) LeaseGrant(ctx context.Context, ttl int64) (int64, error) {
	req := &etcdpb.LeaseGrantRequest{Ttl: ttl}

	var lastErr error
	// 每个节点尝试一次，直到成功或所有节点都失败
	for i := 0; i < c.attemptCount(len(c.leaseClients)); i++ {
		client := c.nextLeaseClient()
		resp, err := client.LeaseGrant(ctx, req)
		if err == nil {
			return resp.GetLeaseId(), nil
		}

		lastErr = err
		if !c.judgeIfRetry(err) {
			// 非连接类错误，换节点也不会成功
			break
		}
	}
	return 0, lastErr
}

// LeaseRevoke 撤销一个租约。
func (c *Client) LeaseRevoke(ctx context.Context, leaseID int64) error {
	req := &etcdpb.LeaseRevokeRequest{LeaseId: leaseID}

	var lastErr error
	for i := 0; i < c.attemptCount(len(c.leaseClients)); i++ {
		client := c.nextLeaseClient()
		_, err := client.LeaseRevoke(ctx, req)
		if err == nil {
			return nil
		}

		lastErr = err
		if !c.judgeIfRetry(err) {
			break
		}
	}
	return lastErr
}

// LeaseKeepAlive 发送一次续租请求（one-shot）。
//
// 服务端的 LeaseKeepAlive 是双向流，但单次续租只需要"发一条、收一条"。
// 这里每次调用建立一条短流，收到响应后立即取消 ctx 关闭底层 HTTP/2 流，
// 避免流泄漏。需要长期续租时由上层（例如 Mutex 的续租协程）按 TTL 周期调用。
func (c *Client) LeaseKeepAlive(ctx context.Context, leaseID int64) error {
	if leaseID <= 0 {
		return fmt.Errorf("client: invalid lease id %d", leaseID)
	}
	req := &etcdpb.LeaseKeepAliveRequest{LeaseId: leaseID}

	var lastErr error
	for i := 0; i < c.attemptCount(len(c.leaseClients)); i++ {
		client := c.nextLeaseClient()

		// 为这一次尝试派生可取消的 ctx：函数返回时 cancel，流随之关闭。
		// 如果直接复用调用方的 ctx，调用方不取消的话这条流会一直活着。
		streamCtx, cancel := context.WithCancel(ctx)
		stream, err := client.LeaseKeepAlive(streamCtx)
		if err != nil {
			cancel()
			lastErr = err
			if !c.judgeIfRetry(err) {
				return lastErr
			}
			// 换节点重试
			continue
		}

		// 建连成功，发送续租请求
		if err := stream.Send(req); err != nil {
			cancel()
			lastErr = err
			if !c.judgeIfRetry(err) {
				return lastErr
			}
			// 换节点重试
			continue
		}

		// 阻塞等待服务端响应
		resp, err := stream.Recv()
		cancel() // 收到响应后立即关闭流，避免泄漏
		if err != nil {
			lastErr = err
			if !c.judgeIfRetry(err) {
				return lastErr
			}
			continue
		}

		// 服务端用 succeeded=false 表达"租约已过期/不存在"。
		// RPC 本身是成功的，但续租语义上已经失败，必须返回错误；
		// 否则上层会误以为锁仍然有效，这是分布式锁最危险的静默错误。
		if !resp.GetSucceeded() {
			return ErrLeaseNotFound
		}
		return nil
	}
	return lastErr
}
