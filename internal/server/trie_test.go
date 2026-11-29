package server

import (
	"slices"
	"strings"
	"testing"
	"time"

	"mini-etcd/internal/mvcc"
)

// newTrieWithPrefixes 构建一棵前缀树，每个前缀注册一个独立 channel，
// 返回前缀树以及 channel -> 前缀 的反查表，方便断言命中了哪些前缀。
func newTrieWithPrefixes(prefixes ...string) (*trieNode, map[chan mvcc.Event]string) {
	root := newTrieNode()
	chans := make(map[chan mvcc.Event]string, len(prefixes))
	for _, prefix := range prefixes {
		ch := make(chan mvcc.Event, 1)
		root.Insert(prefix, ch)
		chans[ch] = prefix
	}
	return root, chans
}

// matchChannels 返回 key 命中节点上的所有 channel，保持 Match 的触发顺序。
func matchChannels(root *trieNode, key string) []chan mvcc.Event {
	var hit []chan mvcc.Event
	root.Match(key, func(chans []chan mvcc.Event) {
		hit = append(hit, chans...)
	})
	return hit
}

// matchPrefixes 返回 key 命中的前缀列表，保持 Match 的触发顺序。
func matchPrefixes(root *trieNode, chans map[chan mvcc.Event]string, key string) []string {
	hit := matchChannels(root, key)
	prefixes := make([]string, 0, len(hit))
	for _, ch := range hit {
		prefixes = append(prefixes, chans[ch])
	}
	return prefixes
}

// trieNodeCount 统计前缀树中的节点总数（含根节点）。
func trieNodeCount(root *trieNode) int {
	count := 1
	for _, child := range root.children {
		count += trieNodeCount(child)
	}
	return count
}

// TestTrieMatch 覆盖常规的逐层匹配、key 短于前缀、key 恰好等于前缀等场景。
func TestTrieMatch(t *testing.T) {
	root, chans := newTrieWithPrefixes("/", "/user/", "/user/123", "/order/")

	tests := []struct {
		name string
		key  string
		want []string
	}{
		{"逐层命中所有前缀", "/user/123/profile", []string{"/", "/user/", "/user/123"}},
		{"只命中根前缀", "/nope", []string{"/"}},
		{"key 恰好等于前缀", "/user/", []string{"/", "/user/"}},
		{"key 比前缀短不命中", "/user", []string{"/"}},
		{"命中其他分支", "/order/1", []string{"/", "/order/"}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := matchPrefixes(root, chans, tt.key)
			if !slices.Equal(got, tt.want) {
				t.Fatalf("Match(%q) = %v, want %v", tt.key, got, tt.want)
			}
		})
	}
}

// TestTrieMatchEmptyPrefix 验证空前缀挂在根节点上，能匹配任意 key（包括空 key）。
func TestTrieMatchEmptyPrefix(t *testing.T) {
	root, chans := newTrieWithPrefixes("")

	for _, key := range []string{"", "a", "/any/key"} {
		got := matchPrefixes(root, chans, key)
		if !slices.Equal(got, []string{""}) {
			t.Fatalf("Match(%q) = %v, want [\"\"]", key, got)
		}
	}
}

// TestTrieMultipleChannelsSamePrefix 验证同一前缀可以挂多个监听者，且按注册顺序全部触发。
func TestTrieMultipleChannelsSamePrefix(t *testing.T) {
	root := newTrieNode()
	ch1 := make(chan mvcc.Event, 1)
	ch2 := make(chan mvcc.Event, 1)
	root.Insert("/a/", ch1)
	root.Insert("/a/", ch2)

	got := matchChannels(root, "/a/1")
	if len(got) != 2 {
		t.Fatalf("命中 %d 个 channel, want 2", len(got))
	}
	if got[0] != ch1 || got[1] != ch2 {
		t.Fatal("命中 channel 的顺序与注册顺序不一致")
	}
}

// TestTrieRemove 覆盖正常移除、重复移除、移除未注册的 channel、
// 共享前缀的节点裁剪，以及全部移除后的彻底剪枝。
func TestTrieRemove(t *testing.T) {
	root := newTrieNode()
	chA := make(chan mvcc.Event, 1)
	chAB := make(chan mvcc.Event, 1)
	root.Insert("/a", chA)
	root.Insert("/ab", chAB)

	// 移除 /a 后，/ab 仍应命中（节点不能因为父前缀注销被误删）。
	if !root.Remove("/a", chA) {
		t.Fatal("Remove(/a) 应返回 true")
	}
	if got := matchChannels(root, "/ab"); len(got) != 1 || got[0] != chAB {
		t.Fatalf("移除 /a 后 /ab 的命中结果错误: %v", got)
	}

	// 重复移除应返回 false，调用方据此不会重复 close channel。
	if root.Remove("/a", chA) {
		t.Fatal("重复 Remove(/a) 应返回 false")
	}

	// 注销一个从未注册在该前缀下的 channel：返回 false，且不影响已注册的监听者。
	chA2 := make(chan mvcc.Event, 1)
	root.Insert("/a", chA2)
	stranger := make(chan mvcc.Event, 1)
	if root.Remove("/a", stranger) {
		t.Fatal("移除未注册的 channel 应返回 false")
	}
	if got := matchChannels(root, "/a"); len(got) != 1 || got[0] != chA2 {
		t.Fatalf("移除陌生 channel 后 /a 的监听者被破坏: %v", got)
	}

	// 前缀不存在时返回 false，不 panic。
	if root.Remove("/nope", chA2) {
		t.Fatal("移除不存在的前缀应返回 false")
	}

	// 全部移除后应自底向上剪枝，只剩根节点。
	if !root.Remove("/a", chA2) {
		t.Fatal("Remove(/a, chA2) 应返回 true")
	}
	if !root.Remove("/ab", chAB) {
		t.Fatal("Remove(/ab) 应返回 true")
	}
	if n := trieNodeCount(root); n != 1 {
		t.Fatalf("全部移除后应只剩根节点，实际有 %d 个节点", n)
	}
}

// TestTrieRemoveThenReinsert 验证节点被裁剪后仍能重新插入并正常匹配。
func TestTrieRemoveThenReinsert(t *testing.T) {
	root := newTrieNode()
	ch := make(chan mvcc.Event, 1)
	root.Insert("/a/b", ch)
	root.Remove("/a/b", ch)

	if n := trieNodeCount(root); n != 1 {
		t.Fatalf("移除后应只剩根节点，实际有 %d 个节点", n)
	}

	ch2 := make(chan mvcc.Event, 1)
	root.Insert("/a/b", ch2)
	if got := matchChannels(root, "/a/b/c"); len(got) != 1 || got[0] != ch2 {
		t.Fatalf("重新插入后匹配失败: %v", got)
	}
}

// TestTrieMatchUTF8 验证按字节匹配与 strings.HasPrefix 的语义一致（UTF-8 多字节安全）。
func TestTrieMatchUTF8(t *testing.T) {
	root, chans := newTrieWithPrefixes("/", "/用户/")

	if got, want := matchPrefixes(root, chans, "/用户/123"), []string{"/", "/用户/"}; !slices.Equal(got, want) {
		t.Fatalf("Match(/用户/123) = %v, want %v", got, want)
	}

	// key 只包含前缀的前半个多字节字符，不能误命中。
	if got, want := matchPrefixes(root, chans, "/用"), []string{"/"}; !slices.Equal(got, want) {
		t.Fatalf("Match(/用) = %v, want %v", got, want)
	}
}

// TestTrieMatchMatchesNaiveHasPrefix 用朴素实现做差分校验：
// 在一组固定前缀/key 上，前缀树的命中集合必须与遍历 + strings.HasPrefix 完全相同。
func TestTrieMatchMatchesNaiveHasPrefix(t *testing.T) {
	prefixes := []string{
		"", "/", "/a", "/ab", "/abc/", "/a/", "/user/",
		"/用户/", "/tenant/0042/", "/tenant/",
	}
	keys := []string{
		"", "/", "/a", "/ab", "/abc", "/abc/", "/abcd", "/a/1",
		"/user/1", "/用户/1", "/tenant/0042/db", "/tenant/0043/db",
		"abc", "/A", "/a/",
	}

	root, chans := newTrieWithPrefixes(prefixes...)

	for _, key := range keys {
		var want []string
		for _, prefix := range prefixes {
			if strings.HasPrefix(key, prefix) {
				want = append(want, prefix)
			}
		}
		slices.Sort(want)

		got := matchPrefixes(root, chans, key)
		slices.Sort(got)

		if !slices.Equal(got, want) {
			t.Errorf("Match(%q) 命中集合 = %v, 朴素实现 = %v", key, got, want)
		}
	}
}

// newWatchTestServer 构造一个只初始化 watch 相关字段的 Server，用于测试 Watch/Unwatch/NotifyWatcher。
func newWatchTestServer() *Server {
	return &Server{
		exactWatchChannels: make(map[string][]chan mvcc.Event),
		prefixTrie:         newTrieNode(),
	}
}

// receiveEvent 在超时内从 channel 读取一个事件，超时或 channel 已关闭直接失败。
func receiveEvent(t *testing.T, ch chan mvcc.Event) mvcc.Event {
	t.Helper()
	select {
	case event, ok := <-ch:
		if !ok {
			t.Fatal("channel 已关闭，未收到事件")
		}
		return event
	case <-time.After(time.Second):
		t.Fatal("等待事件超时")
		return mvcc.Event{}
	}
}

// TestServerNotifyExactAndPrefix 验证精确监听和前缀监听都能收到事件，不相关的前缀收不到。
func TestServerNotifyExactAndPrefix(t *testing.T) {
	s := newWatchTestServer()
	exactCh := s.Watch("/user/1", false)
	prefixCh := s.Watch("/user/", true)
	otherCh := s.Watch("/order/", true)

	event := mvcc.Event{Type: "PUT", Key: "/user/1", Value: "v", Revision: 1}
	s.NotifyWatcher("/user/1", event)

	if got := receiveEvent(t, exactCh); got.Key != "/user/1" || got.Revision != 1 {
		t.Fatalf("精确监听收到错误事件: %+v", got)
	}
	if got := receiveEvent(t, prefixCh); got.Key != "/user/1" || got.Revision != 1 {
		t.Fatalf("前缀监听收到错误事件: %+v", got)
	}
	select {
	case got := <-otherCh:
		t.Fatalf("不相关的前缀收到了事件: %+v", got)
	default:
	}
}

// TestServerUnwatchPrefixClosesChannel 验证注销前缀监听会关闭 channel，
// 且注销后的通知不会向已关闭的 channel 发送（否则会 panic）。
func TestServerUnwatchPrefixClosesChannel(t *testing.T) {
	s := newWatchTestServer()
	ch := s.Watch("/user/", true)

	s.Unwatch("/user/", ch, true)

	select {
	case _, ok := <-ch:
		if ok {
			t.Fatal("注销后 channel 应已关闭")
		}
	case <-time.After(time.Second):
		t.Fatal("等待 channel 关闭超时")
	}

	// 注销后继续通知不应 panic。
	s.NotifyWatcher("/user/1", mvcc.Event{Key: "/user/1"})
}

// TestServerUnwatchPrefixTwice 验证重复注销是安全的 no-op，不会 double close。
func TestServerUnwatchPrefixTwice(t *testing.T) {
	s := newWatchTestServer()
	ch := s.Watch("/user/", true)

	s.Unwatch("/user/", ch, true)
	s.Unwatch("/user/", ch, true) // 第二次必须不 panic
}

// TestServerUnwatchKeepsSiblingPrefix 验证注销父前缀后，
// 以它为前缀的更长的监听仍然有效（节点不能被误裁剪）。
func TestServerUnwatchKeepsSiblingPrefix(t *testing.T) {
	s := newWatchTestServer()
	chA := s.Watch("/a", true)
	chAB := s.Watch("/ab", true)

	s.Unwatch("/a", chA, true)

	select {
	case _, ok := <-chA:
		if ok {
			t.Fatal("已注销的 channel 应已关闭")
		}
	case <-time.After(time.Second):
		t.Fatal("等待 channel 关闭超时")
	}

	s.NotifyWatcher("/ab", mvcc.Event{Key: "/ab"})
	if got := receiveEvent(t, chAB); got.Key != "/ab" {
		t.Fatalf("兄弟前缀收到错误事件: %+v", got)
	}
}
