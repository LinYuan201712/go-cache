package registry

import (
	"context"
	"fmt"
	"log"
	"strings"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
)

const (
	// 服务注册的前缀，所有节点都会注册在这个目录下
	defaultPrefix = "/gocache/nodes/"
)

// Register 将当前节点注册到 etcd，并启动心跳续租
func Register(etcdAddr string, nodeAddr string, stop chan struct{}) error {
	// 1. 初始化 etcd 客户端
	cli, err := clientv3.New(clientv3.Config{
		Endpoints:   []string{etcdAddr},
		DialTimeout: 5 * time.Second,
	})
	if err != nil {
		return fmt.Errorf("create etcd client failed: %v", err)
	}
	defer cli.Close()

	// 2. 创建一个 5 秒的租约 (Lease)
	resp, err := cli.Grant(context.Background(), 5)
	if err != nil {
		return fmt.Errorf("create lease failed: %v", err)
	}

	// 3. 将节点地址写入 etcd，并绑定刚才的租约
	// 键名形如: /gocache/nodes/127.0.0.1:8000
	key := defaultPrefix + nodeAddr
	_, err = cli.Put(context.Background(), key, nodeAddr, clientv3.WithLease(resp.ID))
	if err != nil {
		return fmt.Errorf("register node failed: %v", err)
	}

	// 4. 开启自动心跳续租
	keepAliveCh, err := cli.KeepAlive(context.Background(), resp.ID)
	if err != nil {
		return fmt.Errorf("keep alive failed: %v", err)
	}

	log.Printf("[Registry] node %s registered to etcd", nodeAddr)

	// 5. 监听心跳和退出信号
	for {
		select {
		case err := <-keepAliveCh:
			if err == nil {
				// etcd 集群故障或网络异常导致租约失效，记录日志并可以直接在此处增加重试逻辑
				log.Println("[Registry] keep alive channel closed")
				return nil
			}
		case <-stop:
			// 收到优雅退出信号，主动从 etcd 撤销租约，实现平滑下线
			_, _ = cli.Revoke(context.Background(), resp.ID)
			log.Printf("[Registry] node %s revoked lease and stopped", nodeAddr)
			return nil
		}
	}
}

// Watch 监听 etcd 中节点的变化，并在变化时通过回调函数通知哈希环更新
func Watch(etcdAddr string, updateCallback func(nodes []string)) error {
	cli, err := clientv3.New(clientv3.Config{
		Endpoints:   []string{etcdAddr},
		DialTimeout: 5 * time.Second,
	})
	if err != nil {
		return fmt.Errorf("create etcd client failed: %v", err)
	}
	// 注意：这里的 cli 不能 close，因为 Watch 是一个长期运行的过程

	// 1. 先获取当前已经存在的全部节点
	resp, err := cli.Get(context.Background(), defaultPrefix, clientv3.WithPrefix())
	if err != nil {
		return err
	}

	var nodes []string
	for _, kv := range resp.Kvs {
		nodes = append(nodes, string(kv.Value))
	}
	updateCallback(nodes) // 首次初始化哈希环

	// 2. 开启 Watch 监听后续变化
	watchCh := cli.Watch(context.Background(), defaultPrefix, clientv3.WithPrefix())
	log.Println("[Registry] watching for node changes...")

	for wresp := range watchCh {
		for _, ev := range wresp.Events {
			switch ev.Type {
			case clientv3.EventTypePut:
				log.Printf("[Registry] node joined: %s", string(ev.Kv.Value))
			case clientv3.EventTypeDelete:
				// Delete 事件的 value 是空的，我们需要从 key 中解析出节点地址
				nodeAddr := strings.TrimPrefix(string(ev.Kv.Key), defaultPrefix)
				log.Printf("[Registry] node left: %s", nodeAddr)
			}
		}

		// 每次有变化后，全量拉取一次最新节点列表并更新（保证绝对一致性）
		// 在极端并发场景下，直接增量处理 Events 可能会漏掉状态，全量拉取是最稳妥的做法
		allNodesResp, _ := cli.Get(context.Background(), defaultPrefix, clientv3.WithPrefix())
		var currentNodes []string
		for _, kv := range allNodesResp.Kvs {
			currentNodes = append(currentNodes, string(kv.Value))
		}
		// 触发回调，更新底层的一致性哈希环
		updateCallback(currentNodes)
	}
	return nil
}
