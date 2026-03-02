package gocache

import (
	"fmt"
	"gocache/singleflight"
	"log"
	"sync"
)

// Getter 接口：定义了当缓存未命中时，如何从底层数据源（如 MySQL）获取数据
// 框架使用者需要实现这个接口
type Getter interface {
	Get(key string) ([]byte, error)
}

// GetterFunc 定义一个函数类型，它实现了 Getter 接口
// 这是一个在 Go 语言中非常经典的接口型函数模式，方便使用者直接传入匿名函数
type GetterFunc func(key string) ([]byte, error)

func (f GetterFunc) Get(key string) ([]byte, error) {
	return f(key)
}

// Group 是 GoCache 的核心命名空间，负责将缓存模块和底层获取模块串联起来
type Group struct {
	name       string
	getter     Getter
	mainCache  *ShardedCache       // 第一阶段写的并发分段锁缓存
	loader     *singleflight.Group // 第二阶段写的防缓存击穿神器
	peerPicker PeerPicker          // 第四阶段：用于获取远程节点
}

var (
	mu     sync.RWMutex
	groups = make(map[string]*Group)
)

// NewGroup 实例化一个新的缓存命名空间
func NewGroup(name string, cacheBytes int64, getter Getter) *Group {
	if getter == nil {
		panic("nil Getter")
	}
	mu.Lock()
	defer mu.Unlock()
	g := &Group{
		name:      name,
		getter:    getter,
		mainCache: NewShardedCache(cacheBytes),
		loader:    &singleflight.Group{},
	}
	groups[name] = g
	return g
}

// GetGroup 用来特定名称的 Group，这里使用了只读锁，因为通常读取远比创建频繁
func GetGroup(name string) *Group {
	mu.RLock()
	g := groups[name]
	mu.RUnlock()
	return g
}

// Get 是 GoCache 的核心对外查询方法
func (g *Group) Get(key string) (ByteView, error) {
	if key == "" {
		return ByteView{}, fmt.Errorf("key is required")
	}

	// 1. 尝试从本地并发缓存中获取
	if v, ok := g.mainCache.Get(key); ok {
		log.Printf("[GoCache] hit in local cache: %s", key)
		return v, nil
	}

	// 2. 本地缓存未命中，开始数据加载流程（包含防击穿和后续的远程拉取）
	return g.load(key)
}

// RegisterPeers 将实现了 PeerPicker 接口的 Server 注入到 Group 中
func (g *Group) RegisterPeers(peers PeerPicker) {
	if g.peerPicker != nil {
		panic("RegisterPeerPicker 只能被调用一次")
	}
	g.peerPicker = peers
}

// load 负责处理缓存未命中时的加载逻辑 (单机回源 + 分布式拉取的完美结合)
func (g *Group) load(key string) (ByteView, error) {
	// 无论本地并发有多高，SingleFlight 保证去远端拉取或回源 DB 的动作只执行一次
	viewi, err := g.loader.Do(key, func() (interface{}, error) {

		// 1. 分布式查询逻辑：如果注册了 PeerPicker (说明启用了分布式模式)
		if g.peerPicker != nil {
			// 根据一致性哈希，判断这个 key 归哪个节点管
			if peer, ok := g.peerPicker.PickPeer(key); ok {

				// 发起 gRPC 请求去目标节点拉取数据
				value, err := g.getFromPeer(peer, key)
				if err == nil {
					return value, nil
				}
				// 如果远端节点网络抖动拉取失败，不要立刻报错，而是退化为自己去查数据库 (容灾降级)
				log.Printf("[GoCache] 从远端节点拉取失败，降级为本地回源: %v", err)
			}
		}

		// 2. 如果哈希计算结果是自己（ok == false），或者降级了，就去查本地数据源（如 MySQL）
		return g.getLocally(key)
	})

	if err != nil {
		return ByteView{}, err
	}
	return viewi.(ByteView), nil
}

// getFromPeer 负责发起具体的 gRPC 调用，并将 []byte 结果封装为安全的 ByteView
func (g *Group) getFromPeer(peer PeerGetter, key string) (ByteView, error) {
	// 调用 gRPC 客户端的 Get 方法
	bytes, err := peer.Get(g.name, key)
	if err != nil {
		return ByteView{}, err
	}
	return ByteView{b: bytes}, nil
}

// getLocally 调用用户自定义的 getter 回源拉取数据，并将其存入本地缓存
func (g *Group) getLocally(key string) (ByteView, error) {
	// 调用业务方传入的回源函数（可能是查 MySQL 或 Redis）
	bytes, err := g.getter.Get(key)
	if err != nil {
		return ByteView{}, err
	}

	// 封装成只读的 ByteView，防止外部修改
	value := ByteView{b: cloneBytes(bytes)}

	// 回填到本地缓存中
	g.populateCache(key, value)
	return value, nil
}

func (g *Group) populateCache(key string, value ByteView) {
	// 注意这里直接存入底层字节切片，因为 ByteView 里的 b 是私有的，
	// 我们在 cache.go 中定义 Set 接收的是 []byte，并在内部再次做了一层 clone 保护
	g.mainCache.Set(key, value.b)
}
