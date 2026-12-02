package client

import (
	"context"
	etcdpb "mini-etcd/api/proto"

	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func generateRequestID() string {
	// NewString() 底层会生成一个 v4（纯随机）的 UUID，并直接转成字符串
	return uuid.NewString()
}

// Put 封装 KV Put 操作
func (c *Client) Put(ctx context.Context, key, value string, leaseID int64) error {
	// 构造请求体
	req := &etcdpb.PutRequest{
		Key:       key,
		Value:     value,
		LeaseId:   leaseID,
		RequestID: generateRequestID(), // 生成唯一的 RequestID
	}

	var lastErr error
	// 每个节点尝试一次，直到成功或所有节点都失败
	for i := 0; i < c.attemptCount(len(c.kvClients)); i++ {
		// 拿到当前索引的 client
		client := c.nextKVClient()
		_, err := client.Put(ctx, req)

		if err == nil {
			// 该 client 成功处理了请求，返回 nil
			return nil
		}

		lastErr = err
		if !c.judgeIfRetry(err) {
			// 如果不是连接错误或服务不可用，直接返回错误
			break
		}
	}
	return lastErr
}

// Get 获取指定 Key 的值，如果 Key 不存在返回空字符串和 nil 错误。
func (c *Client) Get(ctx context.Context, key string) (string, error) {
	// 构造请求体
	req := &etcdpb.GetRequest{Key: key}

	var lastErr error
	// 每个节点尝试一次，直到成功或所有节点都失败
	for i := 0; i < c.attemptCount(len(c.kvClients)); i++ {
		// 拿到当前索引的 client
		client := c.nextKVClient()
		resp, err := client.Get(ctx, req)

		if err == nil {
			// 该 client 成功处理了请求，返回 nil
			return resp.Kv.Value, nil
		}
		if status.Code(err) == codes.NotFound {
			// Key 不存在，返回空字符串和 nil 错误
			return "", nil
		}

		lastErr = err
		if !c.judgeIfRetry(err) {
			// 如果不是连接错误或服务不可用，直接返回错误
			break
		}
	}
	return "", lastErr
}

// Txn 发起事务
// err == nil 表示事务被成功处理，但是不代表事务成功
// 根据第一个 bool 返回值判断事务是否成功
func (c *Client) Txn(ctx context.Context, compares []*etcdpb.Compare, success, failure []*etcdpb.Operation) (bool, error) {
	// 构造请求体
	req := &etcdpb.TxnRequest{
		Compares:  compares,
		Success:   success,
		Failure:   failure,
		RequestID: generateRequestID(), // 生成唯一的 RequestID
	}

	var lastErr error
	for i := 0; i < c.attemptCount(len(c.kvClients)); i++ {
		client := c.nextKVClient()
		resp, err := client.Txn(ctx, req)
		if err == nil {
			return resp.Succeeded, nil
		}

		lastErr = err
		if !c.judgeIfRetry(err) {
			// 如果不是连接错误或服务不可用，直接返回错误
			break
		}
	}
	return false, lastErr
}

// Delete 删除指定的键
func (c *Client) Delete(ctx context.Context, key string) error {
	// 构造请求体
	req := &etcdpb.DeleteRequest{
		Key:       key,
		RequestID: generateRequestID(), // 生成唯一的 RequestID
	}

	var lastErr error
	for i := 0; i < c.attemptCount(len(c.kvClients)); i++ {
		client := c.nextKVClient()
		_, err := client.Delete(ctx, req)
		if err == nil {
			// 成功处理，返回 nil
			return nil
		}

		lastErr = err
		if !c.judgeIfRetry(err) {
			break
		}
	}
	return lastErr
}

// Range 获取指定前缀的所有 KV 对
func (c *Client) Range(ctx context.Context, prefix string, limit int64) (map[string]string, error) {
	// 构造请求体
	req := &etcdpb.RangeRequest{Prefix: prefix, Limit: limit}

	var lastErr error
	for i := 0; i < c.attemptCount(len(c.kvClients)); i++ {
		client := c.nextKVClient()
		resp, err := client.Range(ctx, req)
		if err == nil {
			// 成功处理，收集结果并返回
			result := make(map[string]string)
			for _, kv := range resp.Kvs {
				result[kv.Key] = kv.Value
			}
			return result, nil
		}

		lastErr = err
		if !c.judgeIfRetry(err) {
			break
		}
	}
	return nil, lastErr
}
