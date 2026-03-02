package gocache

// PeerPicker 定义了获取远端节点的能力
// 它的实现类（后续配合一致性哈希）需要根据 key 计算出该由哪个节点处理
type PeerPicker interface {
	PickPeer(key string) (peer PeerGetter, ok bool)
}

// PeerGetter 定义了从远端节点拉取数据的能力
// 它的实现类就是一个 gRPC 客户端
type PeerGetter interface {
	Get(group string, key string) ([]byte, error)
}
