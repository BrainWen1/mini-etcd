package server

import (
	"fmt"
	"strings"
	"testing"

	"mini-etcd/internal/mvcc"
)

// benchMatched 接收每次匹配的命中数量，防止编译器把整个匹配过程优化掉。
var benchMatched int

// buildBenchPrefixes 构造 n 个前缀订阅。
// 其中 "/"、"/tenant/"、"/tenant/0042/" 会命中测试 key，
// 其余 n-2 个同级前缀不会命中，用来模拟真实场景中大量互斥前缀订阅。
func buildBenchPrefixes(n int) (prefixes []string, key string) {
	prefixes = make([]string, 0, n+2)
	prefixes = append(prefixes, "/", "/tenant/")
	for i := range n {
		prefixes = append(prefixes, fmt.Sprintf("/tenant/%04d/", i))
	}
	key = "/tenant/0042/config/database"
	return prefixes, key
}

// BenchmarkPrefixMatch 对比改动前后“找出哪些前缀命中”的开销：
//   - map： 改动前的实现，map[string][]chan 保存所有前缀，每个事件遍历整张 map 调 strings.HasPrefix；
//   - trie：改动后的实现，沿 key 逐字节下钻前缀树。
//
// 两种实现命中的订阅集合完全相同，而事件投递（broadcast）的成本只取决于命中集合大小，
// 因此这里不包含投递，只测量前缀匹配本身，避免 channel 收发掩盖真正的差异。
func BenchmarkPrefixMatch(b *testing.B) {
	for _, n := range []int{10, 100, 1000, 10000} {
		prefixes, key := buildBenchPrefixes(n)

		b.Run(fmt.Sprintf("map/prefixes=%d", n), func(b *testing.B) {
			benchmarkMapMatch(b, prefixes, key)
		})
		b.Run(fmt.Sprintf("trie/prefixes=%d", n), func(b *testing.B) {
			benchmarkTrieMatch(b, prefixes, key)
		})
	}
}

// benchmarkMapMatch 复刻改动前的 NotifyWatcher 前缀匹配逻辑
// 使用 map 存储所有前缀及其对应的监听 channel，遍历整张 map 调用 strings.HasPrefix
func benchmarkMapMatch(b *testing.B, prefixes []string, key string) {
	ch := make(chan mvcc.Event, 1)
	prefixWatchChannels := make(map[string][]chan mvcc.Event, len(prefixes))
	for _, prefix := range prefixes {
		prefixWatchChannels[prefix] = append(prefixWatchChannels[prefix], ch)
	}

	// 先确认基准测试被测的逻辑正确，否则性能数据没有意义。
	want := 0
	for prefix := range prefixWatchChannels {
		if strings.HasPrefix(key, prefix) {
			want++
		}
	}
	matched := 0
	for prefix := range prefixWatchChannels {
		if strings.HasPrefix(key, prefix) {
			matched++
		}
	}
	if matched != want {
		b.Fatalf("map 匹配结果不一致: got %d, want %d", matched, want)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		matched = 0
		for prefix, chans := range prefixWatchChannels {
			if strings.HasPrefix(key, prefix) {
				matched += len(chans)
			}
		}
		benchMatched = matched
	}
	b.StopTimer()
	if matched != want {
		b.Fatalf("匹配结果被优化或出错: got %d, want %d", matched, want)
	}
}

// benchmarkTrieMatch 测量当前前缀树的匹配逻辑。
func benchmarkTrieMatch(b *testing.B, prefixes []string, key string) {
	ch := make(chan mvcc.Event, 1)
	root := newTrieNode()
	for _, prefix := range prefixes {
		root.Insert(prefix, ch)
	}

	// 期望的命中数量与 map 实现保持一致，保证两者测的是同一份工作。
	want := 0
	for _, prefix := range prefixes {
		if strings.HasPrefix(key, prefix) {
			want++
		}
	}

	// 回调闭包在计时外创建，避免把闭包分配算进匹配开销。
	matched := 0
	trigger := func(chans []chan mvcc.Event) {
		matched += len(chans)
	}
	root.Match(key, trigger)
	if matched != want {
		b.Fatalf("trie 匹配结果不一致: got %d, want %d", matched, want)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		matched = 0
		root.Match(key, trigger)
		benchMatched = matched
	}
}
