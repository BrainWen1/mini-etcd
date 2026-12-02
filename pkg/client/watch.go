package client

import (
	"context"
	"errors"
	"io"
	"time"

	etcdpb "mini-etcd/api/proto"
)

const (
	watchMinBackoff = 100 * time.Millisecond // 断线重连的最小退避时间
	watchMaxBackoff = 5 * time.Second        // 断线重连的最大退避时间
)

// Watch 监听一个 Key（isPrefix=true 时监听前缀）。
//
// 返回的 channel 在以下情况会被关闭：
//   - 调用方取消 ctx；
//   - 服务端返回了不可重试的错误（参数错误、权限错误等）。
//
// 断线时 SDK 会自动换节点重连，并用最后收到的事件 revision 作为
// start_revision 补发断线期间的事件。业务方只需要从 channel 里读事件；
// 注意 channel 有 100 个缓冲，如果业务方长期不读，读取协程会阻塞在发送上，
// 进而对 gRPC 流形成背压。
func (c *Client) Watch(ctx context.Context, key string, isPrefix bool) (<-chan *etcdpb.Event, error) {
	// 首次订阅：start_revision=0，表示只推送订阅之后的新事件，不补发历史。
	stream, err := c.watchStream(ctx, key, isPrefix, 0)
	if err != nil {
		return nil, err
	}

	eventCh := make(chan *etcdpb.Event, 100) // 带缓冲，防止读取协程与业务方互相卡死
	go func() {
		defer close(eventCh)

		var lastRev uint64 // 最后一条已投递给业务方的事件的 revision
		backoff := watchMinBackoff

		for {
			event, err := stream.Recv()
			if err == nil {
				// 防御：正常服务端不会返回 nil 事件；同时按 revision 去重，
				// 因为重连后的历史补发与实时推送存在重叠窗口。
				if event == nil || event.Revision <= lastRev {
					continue
				}
				select {
				case <-ctx.Done():
					return
				case eventCh <- event:
					// 正常接收到事件，更新 lastRev
					lastRev = event.Revision
				}
				continue // 跳过后面的重试逻辑，继续下一次阻塞接收
			}

			// ctx 被取消导致的 Recv 错误是正常退出，不重连。
			if ctx.Err() != nil {
				return
			}

			// 服务端正常结束流（节点退出等）时 Recv 返回 io.EOF，需要重连；
			// 其他错误只有 Unavailable 值得重试。
			if !errors.Is(err, io.EOF) && !c.judgeIfRetry(err) {
				return
			}

			// 指数退避重连，避免节点持续不可用时把客户端打成忙等。
			for {
				select { // 非阻塞
				case <-ctx.Done():
					// ctx 被取消，不再重连，直接退出
					return
				case <-time.After(backoff):
					// 继续重连
				}

				// 下次重连时退避时间翻倍，直到 watchMaxBackoff
				backoff = min(backoff*2, watchMaxBackoff)

				// 用 lastRev 续传：服务端会先补发 revision > lastRev 的历史事件，
				// 再推送实时事件，保证断线期间的事件不丢。
				stream, err = c.watchStream(ctx, key, isPrefix, lastRev)
				if err == nil {
					// 重试成功，恢复阻塞接收事件
					break
				}
				if !errors.Is(err, io.EOF) && !c.judgeIfRetry(err) {
					return
				}
			}
			// 重连成功，重置退避时间
			backoff = watchMinBackoff
		}
	}()

	// 返回给业务方的 channel 只负责投递事件，关闭 channel 的时机由上面的协程控制
	return eventCh, nil
}

// watchStream 在当前节点列表里依次尝试建立 Watch 流。
// startRev > 0 时服务端会先补发该 revision 之后的历史事件。
func (c *Client) watchStream(ctx context.Context, key string, isPrefix bool, startRev uint64) (etcdpb.Watch_WatchClient, error) {
	req := &etcdpb.WatchRequest{
		Key:           key,
		Prefix:        isPrefix,
		StartRevision: startRev,
	}

	var lastErr error
	for i := 0; i < c.attemptCount(len(c.watchClients)); i++ {
		stream, err := c.nextWatchClient().Watch(ctx, req)
		if err == nil {
			// 成功建立流，返回给上层
			return stream, nil
		}
		lastErr = err
		if !c.judgeIfRetry(err) {
			break
		}
	}
	if lastErr == nil {
		// New 已经保证节点列表非空，这里只是兜底，避免返回 (nil, nil)。
		lastErr = errors.New("client: failed to create watch stream")
	}
	return nil, lastErr
}
