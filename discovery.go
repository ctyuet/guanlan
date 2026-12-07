package guanlan

import "context"

// Discovery 提供 Worker 的地址列表，并在列表变化时推送新值。
//
// WithWorkers 是固定列表的实现；Worker 会增减的部署（例如基于 etcd 的节点发现）通过 WithDiscovery 传入。
// 实现需要遵守：
//
//   - 每次推送完整的列表，而不是增量。空列表表示当前没有 Worker。
//   - 列表只反映成员关系。连接断开由 SDK 自己重连，不要因此把节点移出列表；
//     暂时无法确定成员时（例如连不上 etcd），不要推送，SDK 会继续使用上一份列表。
//   - ctx 结束后关闭返回的 channel。提前关闭会被当作错误记录下来，SDK 继续使用上一份列表。
//
// SDK 在一个协程里依次处理推送，地址的顺序和重复不影响结果。
type Discovery interface {
	Watch(ctx context.Context) <-chan []string
}
