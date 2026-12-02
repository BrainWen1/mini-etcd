package client

import (
	"context"
	etcdpb "mini-etcd/api/proto"
)

// MemberAdd 向集群中添加新节点
func (c *Client) MemberAdd(ctx context.Context, id uint64, raftAddr string, grpcAddr string) error {
	req := &etcdpb.MemberAddRequest{
		Id:       id,
		RaftAddr: raftAddr,
		GrpcAddr: grpcAddr,
	}

	var lastErr error
	for i := 0; i < c.attemptCount(len(c.clusterClient)); i++ {
		client := c.nextClusterClient()
		_, err := client.MemberAdd(ctx, req)

		if err == nil {
			// 成功，直接返回
			return nil
		}

		lastErr = err
		if !c.judgeIfRetry(err) {
			break
		}
	}
	return lastErr
}

// MemberRemove 从集群中移除指定节点
func (c *Client) MemberRemove(ctx context.Context, id uint64) error {
	req := &etcdpb.MemberRemoveRequest{
		Id: id,
	}

	var lastErr error
	for i := 0; i < c.attemptCount(len(c.clusterClient)); i++ {
		client := c.nextClusterClient()
		_, err := client.MemberRemove(ctx, req)

		if err == nil {
			// 成功，直接返回
			return nil
		}

		lastErr = err
		if !c.judgeIfRetry(err) {
			break
		}
	}
	return lastErr
}
