package main

import (
	"flag"
	"fmt"
	"log"
	"net/http"
	"time"

	"gocache" // 替换为你真实的模块名，例如 "github.com/yourname/gocache"
)

// 1. 模拟底层的 MySQL 数据库
var mysqlDB = map[string]string{
	"Tom":  "Tom is a senior golang engineer",
	"Jack": "Jack is a frontend developer",
	"Sam":  "Sam is an algorithms expert",
}

func main() {
	// 解析命令行参数：当前节点的 gRPC 端口 和 HTTP API 端口
	var port int
	var api bool
	flag.IntVar(&port, "port", 8001, "Geecache server port")
	flag.BoolVar(&api, "api", false, "Start a api server?")
	flag.Parse()

	apiAddr := "http://localhost:9999"
	addrMap := map[int]string{
		8001: "127.0.0.1:8001",
		8002: "127.0.0.1:8002",
		8003: "127.0.0.1:8003",
	}

	var addrs []string
	for _, v := range addrMap {
		addrs = append(addrs, v)
	}

	// 2. 实例化缓存命名空间 (Group)
	// 如果缓存不命中，就会调用这个匿名函数去 mysqlDB 里查数据
	group := gocache.NewGroup("scores", 2<<20, gocache.GetterFunc(
		func(key string) ([]byte, error) {
			log.Printf("[SlowDB] 正在从底层数据库搜索 key: %s ...", key)
			// 模拟数据库查询的耗时，体现 SingleFlight 和缓存的价值
			time.Sleep(time.Millisecond * 500)

			if v, ok := mysqlDB[key]; ok {
				return []byte(v), nil
			}
			return nil, fmt.Errorf("数据库中不存在该记录: %s", key)
		}))

	// 3. 启动 gRPC 缓存服务端
	startCacheServer(addrMap[port], group)

	// 4. 如果是主节点，额外启动一个 HTTP API 网关，接收外部真实用户的请求
	if api {
		go startAPIServer(apiAddr, group)
	}

	// 阻塞主协程，防止退出
	select {}
}

// startCacheServer 启动底层 gRPC 节点，并接入 etcd
func startCacheServer(addr string, group *gocache.Group) {
	// 创建 gRPC Server
	server := gocache.NewServer(addr)

	// 将自己作为 PeerPicker 注册到 Group 中，开启分布式路由能力
	group.RegisterPeers(server)

	log.Printf("gocache is running at %s", addr)

	// 启动网络服务并连接本地的 etcd 集群
	go func() {
		// 注意：请确保你的本地 2379 端口运行着 etcd
		err := server.Start("127.0.0.1:2379")
		if err != nil {
			log.Fatal(err)
		}
	}()
}

// startAPIServer 启动一个 HTTP 服务，专门用来接收用户的请求，并去缓存组里拿数据
func startAPIServer(apiAddr string, group *gocache.Group) {
	http.Handle("/api", http.HandlerFunc(
		func(w http.ResponseWriter, r *http.Request) {
			key := r.URL.Query().Get("key")
			if key == "" {
				http.Error(w, "Query 参数 key 不能为空", http.StatusBadRequest)
				return
			}

			// 去缓存组里要数据
			view, err := group.Get(key)
			if err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}

			w.Header().Set("Content-Type", "application/octet-stream")
			w.Write(view.ByteSlice())
		}))
	log.Printf("Frontend API server is running at %s", apiAddr)
	log.Fatal(http.ListenAndServe(apiAddr[7:], nil))
}
