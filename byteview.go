package gocache

//缓存值抽象-整个框架通用的数据表示层,封装一个只读的数据结构

// ByteView 封装真实的字节数组
type ByteView struct {
	b []byte //b储存真实的缓存数据
}

func (v ByteView) Len() int {
	return len(v.b)
}

// ByteSlice 返回一个拷贝，防止外部直接修改底层数组
func (v ByteView) ByteSlice() []byte {
	return cloneBytes(v.b)
}

// cloneBytes 工具函数-创建字节数组的深拷贝
func cloneBytes(b []byte) []byte {
	c := make([]byte, len(b))
	copy(c, b)
	return c
}

// String 将数据转为字符串形式
func (v ByteView) String() string {
	return string(v.b)
}
