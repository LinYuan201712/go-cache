package singleflight

import "sync"

// call 代表正在进行中，或已经结束的一次请求
type call struct {
	wg  sync.WaitGroup // 用于阻塞调用方，等待请求完成
	val interface{}    // 记录真正访问底层数据源返回的结果
	err error          // 记录发生的错误
}

// Group 是 SingleFlight 的主结构，用于管理不同 key 的请求(call)
type Group struct {
	mu sync.Mutex       // 保护内部的 map 不被并发读写引发 panic
	m  map[string]*call // 延迟初始化的 map，记录当前正在处理的请求
}

// Do 方法保证并发场景下，针对同一个 key，传入的 fn 函数只会被执行一次
// fn 是真正去获取数据的动作（比如去查数据库、或者发起 gRPC 请求）
func (g *Group) Do(key string, fn func() (interface{}, error)) (interface{}, error) {
	g.mu.Lock()
	if g.m == nil {
		g.m = make(map[string]*call)
	}

	// 1. 如果发现这个 key 已经在处理中了
	if c, ok := g.m[key]; ok {
		g.mu.Unlock()
		c.wg.Wait()         // 阻塞当前 goroutine，等待那个真正在干活的 goroutine 完工
		return c.val, c.err // 完工后，直接共享别人拿到的结果
	}

	// 2. 如果是第一个到达的请求，创建一个 call 记录
	c := new(call)
	c.wg.Add(1)  // 声明有任务正在进行
	g.m[key] = c // 将这个 key 注册到 map 中，告诉后续的请求：我正在处理了！
	g.mu.Unlock()

	// 3. 真正去调用传进来的函数（例如去查 DB 或者发起网络请求）
	// 注意：这里是在锁释放之后执行的，所以不会阻塞其他不同 key 的请求
	c.val, c.err = fn()

	// 4. 数据拿到了，通知所有在 c.wg.Wait() 阻塞等待的 goroutine 可以往下走了
	c.wg.Done()

	// 5. 清理工作：这个 key 的请求已经处理完了，从 map 中删掉
	// 这样下次再请求这个 key 时，如果缓存里又没有，就可以重新发起请求了
	g.mu.Lock()
	delete(g.m, key)
	g.mu.Unlock()

	return c.val, c.err
}
