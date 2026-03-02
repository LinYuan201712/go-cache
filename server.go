package gocache

import (
	"context"
	"fmt"
	"gocache/consistenthash"
	"gocache/pb"
	"gocache/registry"
	"google.golang.org/grpc"
	"log"
	"net"
	"sync"
)

const (
	defaultReplicas = 50 // 一致性哈希的默认虚拟节点倍数
)

// 确保 Server 实现了 PeerPicker 接口，能够在编译期报错检查
var _ PeerPicker = (*Server)(nil)

// Server 既充当 gRPC 的服务端，也管理着通向其他节点的 gRPC 客户端连接池
type Server struct {
	pb.UnimplementedGroupCacheServer

	self     string                 // 当前节点的地址，例如 "127.0.0.1:8000"
	status   bool                   // 服务运行状态
	mu       sync.Mutex             // 保护 clients 和 hashRing 不被并发读写引发 panic
	clients  map[string]*grpcClient // 维护到其他节点的 gRPC 客户端连接池
	hashRing *consistenthash.Map    // 核心组件：一致性哈希环
}

// NewServer 初始化节点网络服务
func NewServer(self string) *Server {
	return &Server{
		self:    self,
		clients: make(map[string]*grpcClient),
	}
}

// --- 服务端核心实现 ---

// Get 实现 Protobuf 中定义的 RPC 接口
// 当其他节点向本机拉取数据时，会触发此方法
func (s *Server) Get(ctx context.Context, req *pb.GetRequest) (*pb.GetResponse, error) {
	group := req.GetGroup()
	key := req.GetKey()

	g := GetGroup(group)
	if g == nil {
		return nil, fmt.Errorf("group not found: %s", group)
	}

	// 这里的 g.Get 会调用我们在 gocache.go 中写好的防击穿核心逻辑
	view, err := g.Get(key)
	if err != nil {
		return nil, err
	}

	return &pb.GetResponse{Value: view.ByteSlice()}, nil
}

// SetPeers 接收从 etcd 传来的最新节点列表，全量重建哈希环和客户端池
func (s *Server) SetPeers(peers ...string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	// 重新实例化一致性哈希环
	s.hashRing = consistenthash.New(defaultReplicas, nil)
	s.hashRing.Add(peers...)

	// 为每个新节点创建 gRPC 客户端实例
	s.clients = make(map[string]*grpcClient)
	for _, peer := range peers {
		s.clients[peer] = &grpcClient{addr: peer}
	}
}

// PickPeer 实现了 PeerPicker 接口，根据 key 的哈希值，返回负责该 key 的远程节点客户端
func (s *Server) PickPeer(key string) (PeerGetter, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.hashRing == nil {
		return nil, false
	}

	// 1. 从哈希环获取负责该 key 的目标节点 IP
	peerAddr := s.hashRing.Get(key)

	// 2. 如果算出来的节点刚好就是自己（s.self），或者哈希环为空，返回 false
	// 这意味着告诉调用方："不需要走网络了，我自己就是这个数据的主节点，直接查本地吧！"
	if peerAddr == "" || peerAddr == s.self {
		return nil, false
	}

	log.Printf("[Server %s] 路由决策：Key '%s' 分配给节点 %s", s.self, key, peerAddr)
	return s.clients[peerAddr], true
}

// Start 启动当前节点的 gRPC 服务，并接入 etcd
// etcdAddr: etcd 集群地址，例如 "127.0.0.1:2379"
func (s *Server) Start(etcdAddr string) error {
	s.status = true
	lis, err := net.Listen("tcp", s.self)
	if err != nil {
		return fmt.Errorf("failed to listen: %v", err)
	}

	grpcServer := grpc.NewServer()
	pb.RegisterGroupCacheServer(grpcServer, s)

	// 1. 启动 etcd 节点注册与保活 (在后台协程运行，不阻塞主流程)
	stop := make(chan struct{})
	go func() {
		err := registry.Register(etcdAddr, s.self, stop)
		if err != nil {
			log.Fatalf("etcd register failed: %v", err)
		}
	}()

	// 2. 启动 etcd 节点监听 (Watch)
	go func() {
		// Watch 只要发现集群节点变化，就会触发回调函数
		err := registry.Watch(etcdAddr, func(nodes []string) {
			log.Printf("[Server %s] 收到 etcd 节点更新: %v", s.self, nodes)
			s.SetPeers(nodes...) // 触发一致性哈希环的重构
		})
		if err != nil {
			log.Fatalf("etcd watch failed: %v", err)
		}
	}()

	log.Printf("[GoCache Server] 启动成功，监听地址: %s", s.self)
	return grpcServer.Serve(lis)
}

// --- 客户端核心实现 ---

// grpcClient 包装了 gRPC 真正的客户端，并实现了 PeerGetter 接口
type grpcClient struct {
	addr string // 目标节点地址
}

// Get 实现了 PeerGetter 接口，充当客户端向其他远端节点发起 gRPC 请求
func (c *grpcClient) Get(group string, key string) ([]byte, error) {
	// 注意：生产环境中这里应该使用连接池（如 grpc.Dial 的长连接），
	// 这里为了演示核心流程，每次请求临时建立连接，后续可以优化为单例复用。
	conn, err := grpc.Dial(c.addr, grpc.WithInsecure())
	if err != nil {
		return nil, err
	}
	defer conn.Close()

	client := pb.NewGroupCacheClient(conn)
	req := &pb.GetRequest{
		Group: group,
		Key:   key,
	}

	// 发起真正的网络调用
	res, err := client.Get(context.Background(), req)
	if err != nil {
		return nil, fmt.Errorf("reading response body error: %v", err)
	}

	return res.GetValue(), nil
}
