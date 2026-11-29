package server

import (
	"mini-etcd/internal/mvcc"
)

// trieNode 是一个前缀树节点，用于存储前缀和对应的监听 channel。
type trieNode struct {
	// children 存储子节点，key 是当前节点的字符，value 是对应的子节点
	// 由于用户的 key 通常是 ASCII 可见字符，用 map[byte] 相比于用 map[rune] 更节省内存
	children map[byte]*trieNode

	// 如果当前节点是一个前缀的结尾，这里存放监听该前缀的所有 channel
	channels []chan mvcc.Event
}

func newTrieNode() *trieNode {
	return &trieNode{
		children: make(map[byte]*trieNode),
	}
}

// Insert 插入一个前缀及其对应的监听 channel
func (t *trieNode) Insert(prefix string, ch chan mvcc.Event) {
	// 先拿到根节点
	node := t
	// 逐字符遍历前缀，构建前缀树
	for i := 0; i < len(prefix); i++ {
		c := prefix[i]
		if _, ok := node.children[c]; !ok {
			// 如果当前字符的子节点不存在，就创建一个新的子节点
			node.children[c] = newTrieNode()
		}
		// 移动到子节点，继续处理下一个字符
		node = node.children[c]
	}
	// 当遍历完前缀后，node 就是前缀的结尾节点，将 channel 添加到该节点的 channels 列表中
	node.channels = append(node.channels, ch)
}

// Remove 移除一个监听 channel。
// 返回 true 表示该 channel 确实被移除，调用方可以据此安全地关闭 channel；
// 如果前缀或 channel 不存在则返回 false，避免重复注销时关闭已关闭的 channel。
func (t *trieNode) Remove(prefix string, target chan mvcc.Event) bool {
	node := t
	// path 记录从根节点到目标节点的完整路径
	// 提前预分配容量，避免多次扩容
	path := make([]*trieNode, 0, len(prefix)+1)
	path = append(path, t) // 放入根节点

	for i := 0; i < len(prefix); i++ {
		c := prefix[i]
		if _, ok := node.children[c]; !ok {
			return false // 前缀不存在
		}
		node = node.children[c]
		path = append(path, node) // 记录路径
	}

	// 找到节点后，从切片中移除指定的 channel
	removed := false
	for i, ch := range node.channels {
		if ch == target {
			node.channels = append(node.channels[:i], node.channels[i+1:]...)
			removed = true
			break
		}
	}
	if !removed {
		// channel 没有注册在该前缀下，不能裁剪节点（节点可能仍属于其他监听者）
		return false
	}

	// 自底向上回溯，剪裁废弃的节点
	// len(path) == len(prefix)+1，path[0] 是根节点，path[len(path)-1] 是目标节点
	// 从 len(prefix) 开始回溯，直到 1（因为 path[0] 是根节点，不能删除）
	for i := len(prefix); i > 0; i-- {
		currNode := path[i]
		parentNode := path[i-1]
		charToRemove := prefix[i-1] // len(prefix)-1 -> 0

		// 如果当前节点没有任何监听者，且没有任何子节点了
		if len(currNode.channels) == 0 && len(currNode.children) == 0 {
			// 从父节点的 map 里把它彻底干掉
			delete(parentNode.children, charToRemove)
		} else {
			// 如果当前节点还有其他监听者，或者还有其他的子节点分支，
			// 说明这棵子树不能被删除，直接 break 停止向上回溯
			break
		}
	}
	return true
}

// Match 查找所有匹配该 key 的前缀，并触发回调
// 假设 key="/user/123" 且注册了前缀 "/" 和 "/user/"
// 当遍历到 '/' 和 "/user/" 时，都会触发对应的 channel
func (t *trieNode) Match(key string, trigger func([]chan mvcc.Event)) {
	node := t

	// 检查空前缀（如果存在的话）
	if len(node.channels) > 0 {
		trigger(node.channels)
	}

	// 逐字节匹配 key
	for i := 0; i < len(key); i++ {
		c := key[i]
		nextNode, ok := node.children[c]
		if !ok {
			// 树中无法继续匹配，直接返回
			return
		}
		node = nextNode

		// 如果这个节点是一个前缀的结尾，触发通知
		if len(node.channels) > 0 {
			trigger(node.channels)
		}
	}
}
