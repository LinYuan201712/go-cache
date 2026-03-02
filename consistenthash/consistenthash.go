package consistenthash

import (
	"hash/crc32"
	"sort"
	"strconv"
)

// Hash 定义了生成哈希值的函数类型，允许替换成其他哈希算法，默认为 crc32.ChecksumIEEE
type Hash func(data []byte) uint32

// Map 是一致性哈希算法的主结构
type Map struct {
	hash     Hash
	replicas int            // 默认的虚拟节点倍数
	keys     []int          // 哈希环，存放所有的虚拟节点哈希值（必须保持排序状态）
	hashMap  map[int]string // 虚拟节点与真实节点的映射表，键是虚拟节点的哈希值，值是真实节点的名称
}

// New 创建一个 Map 实例，允许自定义虚拟节点倍数和 Hash 函数
func New(replicas int, fn Hash) *Map {
	m := &Map{
		replicas: replicas,
		hash:     fn,
		hashMap:  make(map[int]string),
	}
	if m.hash == nil {
		m.hash = crc32.ChecksumIEEE
	}
	return m
}

// Add 添加真实物理节点（使用默认的虚拟节点倍数）
// 传入真实的节点名称，如 "192.168.1.1:8000"
func (m *Map) Add(keys ...string) {
	for _, key := range keys {
		m.AddWithReplicas(key, m.replicas)
	}
}

// AddWithReplicas 添加真实节点，并允许自定义该节点的虚拟节点数量（实现自适应负载均衡的核心）
// 性能强的节点可以传入更大的 replicas，在环上占据更多位置
func (m *Map) AddWithReplicas(nodeName string, replicas int) {
	for i := 0; i < replicas; i++ {
		// 生成虚拟节点名称，如 "0-192.168.1.1:8000"
		virtualKey := []byte(strconv.Itoa(i) + "-" + nodeName)
		hash := int(m.hash(virtualKey))

		m.keys = append(m.keys, hash) // 添加到哈希环
		m.hashMap[hash] = nodeName    // 建立虚拟节点到真实节点的映射
	}
	// 对哈希环上的哈希值进行排序，以便后续使用二分查找
	sort.Ints(m.keys)
}

// Get 根据数据的 Key，顺时针在哈希环上寻找最近的真实节点
func (m *Map) Get(key string) string {
	if len(m.keys) == 0 {
		return ""
	}

	// 计算被查询 key 的哈希值
	hash := int(m.hash([]byte(key)))

	// 使用二分查找算法（O(log N)），找到第一个匹配的虚拟节点的下标
	// sort.Search 会返回在 [0, n) 中满足 f(i) 为 true 的最小索引 i
	idx := sort.Search(len(m.keys), func(i int) bool {
		return m.keys[i] >= hash
	})

	// 如果 idx == len(m.keys)，说明 key 的哈希值大于环上最大的虚拟节点哈希值
	// 此时应该顺时针回到环的起点（取模操作 idx%len(m.keys) 实现了环状结构）
	return m.hashMap[m.keys[idx%len(m.keys)]]
}

// Remove 移除真实物理节点及其所有虚拟节点（用于节点宕机或下线时）
func (m *Map) Remove(nodeName string) {
	// 这里为了简单，假设被移除的节点使用的是默认的 replicas。
	// 实际生产中可以遍历 hashMap 找出所有 value == nodeName 的 key 进行删除。
	for i := 0; i < m.replicas; i++ {
		virtualKey := []byte(strconv.Itoa(i) + "-" + nodeName)
		hash := int(m.hash(virtualKey))

		// 从 hashMap 中删除
		delete(m.hashMap, hash)

		// 从哈希环切片中删除（利用二分查找定位并删除，保持排序）
		idx := sort.SearchInts(m.keys, hash)
		if idx < len(m.keys) && m.keys[idx] == hash {
			m.keys = append(m.keys[:idx], m.keys[idx+1:]...)
		}
	}
}
