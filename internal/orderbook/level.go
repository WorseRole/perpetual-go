// Package orderbook 实现基于红黑树的撮合订单簿。
//
// 结构：
//
//	OrderBook
//	  ├── bids（红黑树，按价格降序）← 最优买价在树最左
//	  └── asks（红黑树，按价格升序）← 最优卖价在树最左
//
// 每个价格节点（PriceLevel）维护一个 FIFO 队列，
// 相同价格按时间优先（time priority）撮合。
package orderbook

import (
	"math/big"
	"time"

	"github.com/metanode/perpetual-go/pkg/types"
)

// BookOrder 是挂单簿中的一条挂单记录。
type BookOrder struct {
	OrderID   string      // 业务层唯一 ID
	Order     types.Order // 原始订单
	Signature []byte      // EIP-712 签名
	Remaining *big.Int    // 剩余可成交 paper 数量（绝对值）
	CreatedAt time.Time   // 入队时间，用于 FIFO
}

// PriceLevel 对应订单簿中同一价格的队列。
type PriceLevel struct {
	// Price = |creditAmount| / |paperAmount|，用 big.Rat 表示精确比值
	Price  *big.Rat
	Orders []*BookOrder // FIFO 顺序
}

// Push 将订单追加到队尾。
func (pl *PriceLevel) Push(o *BookOrder) {
	pl.Orders = append(pl.Orders, o)
}

// PopFront 弹出队头（已全部成交的订单）。
func (pl *PriceLevel) PopFront() {
	if len(pl.Orders) > 0 {
		pl.Orders = pl.Orders[1:]
	}
}

// Front 返回队头订单（不弹出）。
func (pl *PriceLevel) Front() *BookOrder {
	if len(pl.Orders) == 0 {
		return nil
	}
	return pl.Orders[0]
}

// Empty 返回此价格层是否为空。
func (pl *PriceLevel) Empty() bool { return len(pl.Orders) == 0 }
