package client

import (
	"context"
	"errors"
	"io"
	"net"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	etcdpb "mini-etcd/api/proto"
)

const bufSize = 1024 * 1024 // 1MB 缓冲区

// fakeServer 是一个只存在于内存里的服务端实现，用于通过 bufconn 测试 SDK。
//
// 只实现 KV / Watch / Lease 三个基础服务（Cluster 不在测试范围内），
// 数据保存在内存 map 里，Watch 通过内存广播通道推送事件。
type fakeServer struct {
	etcdpb.UnimplementedKVServer
	etcdpb.UnimplementedWatchServer
	etcdpb.UnimplementedLeaseServer

	mu        sync.Mutex
	data      map[string]string
	rev       uint64
	subs      map[chan *etcdpb.Event]struct{}
	nextLease int64
	leases    map[int64]struct{}
}

func newFakeServer() *fakeServer {
	return &fakeServer{
		data:   make(map[string]string),
		subs:   make(map[chan *etcdpb.Event]struct{}),
		leases: make(map[int64]struct{}),
	}
}

// broadcastLocked 递增 revision 并向所有订阅者投递事件，调用方必须持有 s.mu。
// 投递使用非阻塞发送，避免慢消费者卡住写路径。
func (s *fakeServer) broadcastLocked(typ etcdpb.EventType, key, value string) {
	s.rev++
	ev := &etcdpb.Event{Type: typ, Key: key, Value: value, Revision: s.rev}
	for ch := range s.subs {
		select {
		case ch <- ev:
		default:
		}
	}
}

func (s *fakeServer) Put(_ context.Context, req *etcdpb.PutRequest) (*etcdpb.PutResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.data[req.Key] = req.Value
	s.broadcastLocked(etcdpb.EventType_EVENT_TYPE_PUT, req.Key, req.Value)
	return &etcdpb.PutResponse{}, nil
}

func (s *fakeServer) Get(_ context.Context, req *etcdpb.GetRequest) (*etcdpb.GetResponse, error) {
	s.mu.Lock()
	value, ok := s.data[req.Key]
	s.mu.Unlock()

	if !ok {
		return nil, status.Errorf(codes.NotFound, "key %q not found", req.Key)
	}
	return &etcdpb.GetResponse{Kv: &etcdpb.KeyValue{Key: req.Key, Value: value}}, nil
}

func (s *fakeServer) Delete(_ context.Context, req *etcdpb.DeleteRequest) (*etcdpb.DeleteResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if _, ok := s.data[req.Key]; ok {
		delete(s.data, req.Key)
		s.broadcastLocked(etcdpb.EventType_EVENT_TYPE_DELETE, req.Key, "")
	}
	return &etcdpb.DeleteResponse{}, nil
}

func (s *fakeServer) Range(_ context.Context, req *etcdpb.RangeRequest) (*etcdpb.RangeResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	keys := make([]string, 0, len(s.data))
	for key := range s.data {
		if strings.HasPrefix(key, req.Prefix) {
			keys = append(keys, key)
		}
	}
	sort.Strings(keys)
	if req.Limit > 0 && int64(len(keys)) > req.Limit {
		keys = keys[:req.Limit]
	}

	resp := &etcdpb.RangeResponse{}
	for _, key := range keys {
		resp.Kvs = append(resp.Kvs, &etcdpb.KeyValue{Key: key, Value: s.data[key]})
	}
	return resp, nil
}

// Txn 只实现测试需要的最小语义：compares 全部成立走 success 分支，
// 否则走 failure 分支。
func (s *fakeServer) Txn(_ context.Context, req *etcdpb.TxnRequest) (*etcdpb.TxnResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	succeeded := true
	for _, cmp := range req.Compares {
		equal := s.data[cmp.Key] == cmp.Value
		if cmp.Op == etcdpb.CompareOp_COMPARE_OP_NOT_EQUAL {
			equal = !equal
		}
		if !equal {
			succeeded = false
			break
		}
	}

	ops := req.Failure
	if succeeded {
		ops = req.Success
	}
	for _, op := range ops {
		switch op.Op {
		case etcdpb.OperationType_OPERATION_TYPE_PUT:
			s.data[op.Key] = op.Value
			s.broadcastLocked(etcdpb.EventType_EVENT_TYPE_PUT, op.Key, op.Value)
		case etcdpb.OperationType_OPERATION_TYPE_DELETE:
			delete(s.data, op.Key)
			s.broadcastLocked(etcdpb.EventType_EVENT_TYPE_DELETE, op.Key, "")
		}
	}
	return &etcdpb.TxnResponse{Succeeded: succeeded}, nil
}

func (s *fakeServer) Watch(req *etcdpb.WatchRequest, stream etcdpb.Watch_WatchServer) error {
	ch := make(chan *etcdpb.Event, 16)

	s.mu.Lock()
	s.subs[ch] = struct{}{}
	s.mu.Unlock()

	defer func() {
		s.mu.Lock()
		delete(s.subs, ch)
		s.mu.Unlock()
	}()

	for {
		select {
		case <-stream.Context().Done():
			return nil
		case ev := <-ch:
			if ev.Revision <= req.StartRevision {
				continue
			}
			if req.Prefix {
				if !strings.HasPrefix(ev.Key, req.Key) {
					continue
				}
			} else if ev.Key != req.Key {
				continue
			}
			if err := stream.Send(ev); err != nil {
				return err
			}
		}
	}
}

func (s *fakeServer) LeaseGrant(_ context.Context, req *etcdpb.LeaseGrantRequest) (*etcdpb.LeaseGrantResponse, error) {
	if req.Ttl <= 0 {
		return nil, status.Error(codes.InvalidArgument, "ttl must be positive")
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	s.nextLease++
	id := s.nextLease
	s.leases[id] = struct{}{}
	return &etcdpb.LeaseGrantResponse{LeaseId: id}, nil
}

func (s *fakeServer) LeaseRevoke(_ context.Context, req *etcdpb.LeaseRevokeRequest) (*etcdpb.LeaseRevokeResponse, error) {
	s.mu.Lock()
	delete(s.leases, req.LeaseId)
	s.mu.Unlock()
	return &etcdpb.LeaseRevokeResponse{}, nil
}

func (s *fakeServer) LeaseKeepAlive(stream etcdpb.Lease_LeaseKeepAliveServer) error {
	for {
		req, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}

		s.mu.Lock()
		_, ok := s.leases[req.LeaseId]
		s.mu.Unlock()

		resp := &etcdpb.LeaseKeepAliveResponse{LeaseId: req.LeaseId, Succeeded: ok}
		if ok {
			resp.Ttl = 10
		}
		if err := stream.Send(resp); err != nil {
			return err
		}
	}
}

// subCount 返回当前 Watch 订阅数，测试里用来等待服务端注册完成。
func (s *fakeServer) subCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.subs)
}

// newTestClient 启动一个走 bufconn 的内存 gRPC 服务，并返回连接它的 SDK Client。
func newTestClient(t *testing.T) (*Client, *fakeServer) {
	t.Helper()

	fake := newFakeServer()
	lis := bufconn.Listen(bufSize)

	grpcServer := grpc.NewServer()
	etcdpb.RegisterKVServer(grpcServer, fake)
	etcdpb.RegisterWatchServer(grpcServer, fake)
	etcdpb.RegisterLeaseServer(grpcServer, fake)
	go func() { _ = grpcServer.Serve(lis) }()
	t.Cleanup(grpcServer.Stop)

	c, err := New(
		[]string{"passthrough:///bufnet"},
		WithInsecure(), // bufconn 是进程内内存连接，不经过网络
		WithDialOptions(grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return lis.DialContext(ctx)
		})),
		WithCallTimeout(5*time.Second),
	)
	if err != nil {
		grpcServer.Stop()
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() { _ = c.Close() })

	return c, fake
}

func waitForSubscribers(t *testing.T, s *fakeServer, want int) {
	t.Helper()

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if s.subCount() >= want {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("等待 Watch 订阅注册超时：期望 %d，实际 %d", want, s.subCount())
}

func TestKVWithBufconn(t *testing.T) {
	c, _ := newTestClient(t)
	ctx := context.Background()

	if err := c.Put(ctx, "k1", "v1", 0); err != nil {
		t.Fatalf("Put: %v", err)
	}
	got, err := c.Get(ctx, "k1")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if got != "v1" {
		t.Fatalf("Get(k1) = %q, want %q", got, "v1")
	}

	// 不存在的 key 返回空字符串和 nil 错误。
	got, err = c.Get(ctx, "missing")
	if err != nil {
		t.Fatalf("Get(missing): %v", err)
	}
	if got != "" {
		t.Fatalf("Get(missing) = %q, want empty", got)
	}

	// Range 按前缀匹配，且 limit 生效。
	for key, value := range map[string]string{"app/a": "1", "app/b": "2", "other/c": "3"} {
		if err := c.Put(ctx, key, value, 0); err != nil {
			t.Fatalf("Put(%s): %v", key, err)
		}
	}
	kvs, err := c.Range(ctx, "app/", 0)
	if err != nil {
		t.Fatalf("Range: %v", err)
	}
	if len(kvs) != 2 || kvs["app/a"] != "1" || kvs["app/b"] != "2" {
		t.Fatalf("Range(app/) = %v, want app/a=1 app/b=2", kvs)
	}
	kvs, err = c.Range(ctx, "app/", 1)
	if err != nil {
		t.Fatalf("Range with limit: %v", err)
	}
	if len(kvs) != 1 {
		t.Fatalf("Range(app/, 1) 返回 %d 条，want 1", len(kvs))
	}

	// Txn：条件成立走 success 分支。
	succeeded, err := c.Txn(ctx,
		[]*etcdpb.Compare{{Key: "k1", Op: etcdpb.CompareOp_COMPARE_OP_EQUAL, Value: "v1"}},
		[]*etcdpb.Operation{{Op: etcdpb.OperationType_OPERATION_TYPE_PUT, Key: "k1", Value: "v2"}},
		nil,
	)
	if err != nil {
		t.Fatalf("Txn: %v", err)
	}
	if !succeeded {
		t.Fatal("Txn 期望走 success 分支")
	}
	if got, _ := c.Get(ctx, "k1"); got != "v2" {
		t.Fatalf("Txn 后 Get(k1) = %q, want %q", got, "v2")
	}

	// Txn：条件不成立走 failure 分支。
	succeeded, err = c.Txn(ctx,
		[]*etcdpb.Compare{{Key: "k1", Op: etcdpb.CompareOp_COMPARE_OP_EQUAL, Value: "not-v2"}},
		nil,
		[]*etcdpb.Operation{{Op: etcdpb.OperationType_OPERATION_TYPE_PUT, Key: "k1", Value: "fallback"}},
	)
	if err != nil {
		t.Fatalf("Txn: %v", err)
	}
	if succeeded {
		t.Fatal("Txn 条件不成立时应走 failure 分支")
	}
	if got, _ := c.Get(ctx, "k1"); got != "fallback" {
		t.Fatalf("Txn failure 分支后 Get(k1) = %q, want %q", got, "fallback")
	}

	// Delete 之后 key 不存在。
	if err := c.Delete(ctx, "k1"); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	if got, err := c.Get(ctx, "k1"); err != nil || got != "" {
		t.Fatalf("Delete 后 Get(k1) = %q, %v，want empty, nil", got, err)
	}
}

func TestWatchWithBufconn(t *testing.T) {
	c, fake := newTestClient(t)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	events, err := c.Watch(ctx, "watch/", true)
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}
	waitForSubscribers(t, fake, 1)

	// 监听建立之后发生的写入才会被推送。
	if err := c.Put(ctx, "watch/a", "1", 0); err != nil {
		t.Fatalf("Put: %v", err)
	}
	// 不匹配前缀的 key 不应该被推送到这个订阅。
	if err := c.Put(ctx, "other/b", "2", 0); err != nil {
		t.Fatalf("Put(other/b): %v", err)
	}

	select {
	case ev, ok := <-events:
		if !ok {
			t.Fatal("事件通道意外关闭")
		}
		if ev.Key != "watch/a" || ev.Value != "1" {
			t.Fatalf("收到事件 key=%q value=%q，want watch/a=1", ev.Key, ev.Value)
		}
		if ev.Type != etcdpb.EventType_EVENT_TYPE_PUT {
			t.Fatalf("事件类型 = %v，want PUT", ev.Type)
		}
		if ev.Revision == 0 {
			t.Fatal("事件 revision 不应为 0")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("等待 Watch 事件超时")
	}

	// 取消 ctx 之后事件通道应该被关闭；取消前缓冲里可能还有事件，先读完。
	cancel()
	timeout := time.After(3 * time.Second)
	for {
		select {
		case _, ok := <-events:
			if !ok {
				return
			}
		case <-timeout:
			t.Fatal("取消 ctx 后 Watch 通道未关闭")
		}
	}
}

func TestLeaseWithBufconn(t *testing.T) {
	c, _ := newTestClient(t)
	ctx := context.Background()

	id, err := c.LeaseGrant(ctx, 10)
	if err != nil {
		t.Fatalf("LeaseGrant: %v", err)
	}
	if id <= 0 {
		t.Fatalf("LeaseGrant 返回非法 ID %d", id)
	}

	if err := c.LeaseKeepAlive(ctx, id); err != nil {
		t.Fatalf("LeaseKeepAlive: %v", err)
	}

	if err := c.LeaseRevoke(ctx, id); err != nil {
		t.Fatalf("LeaseRevoke: %v", err)
	}

	// 撤销之后再续租，SDK 应返回 ErrLeaseNotFound 哨兵错误。
	if err := c.LeaseKeepAlive(ctx, id); !errors.Is(err, ErrLeaseNotFound) {
		t.Fatalf("撤销后续租 err = %v，want ErrLeaseNotFound", err)
	}

	if err := c.LeaseKeepAlive(ctx, 0); err == nil {
		t.Fatal("LeaseKeepAlive(0) 应返回错误")
	}
}
