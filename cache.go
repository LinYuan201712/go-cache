package gocache

import (
	"gocache/lru"
	"hash/crc32"
	"sync"
)

const shardCount = 256 // 分片数量，一般设为 2 的幂次方

// cacheShard 是单个带锁的缓存分片
type cacheShard struct {
	mu         sync.RWMutex
	lru        *lru.Cache
	cacheBytes int64
}

func (s *cacheShard) get(key string) (value ByteView, ok bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.lru == nil {
		return
	}
	if v, ok := s.lru.Get(key); ok {
		return v.(ByteView), ok
	}
	return
}

func (s *cacheShard) add(key string, value ByteView) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.lru == nil {
		s.lru = lru.New(s.cacheBytes, nil)
	}
	s.lru.Add(key, value)
}

// ShardedCache 管理多个分片
type ShardedCache struct {
	shards [shardCount]*cacheShard
}

// NewShardedCache 初始化分段锁缓存
func NewShardedCache(maxBytes int64) *ShardedCache {
	sc := &ShardedCache{}
	// 将总内存平均分配给各个分片
	bytesPerShard := maxBytes / shardCount
	for i := 0; i < shardCount; i++ {
		sc.shards[i] = &cacheShard{
			cacheBytes: bytesPerShard,
		}
	}
	return sc
}

// getShard 根据 key 的哈希值定位到具体的某一个分片
func (sc *ShardedCache) getShard(key string) *cacheShard {
	hash := crc32.ChecksumIEEE([]byte(key))
	return sc.shards[hash%shardCount] // 哈希取模定位
}

// Get 从分段缓存中获取数据
func (sc *ShardedCache) Get(key string) (ByteView, bool) {
	return sc.getShard(key).get(key)
}

// Set 向分段缓存中写入数据
func (sc *ShardedCache) Set(key string, value []byte) {
	sc.getShard(key).add(key, ByteView{b: cloneBytes(value)})
}
