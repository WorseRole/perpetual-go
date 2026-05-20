package orderbook

import (
	"math/big"
	"sync"

	rbtree "github.com/emirpasic/gods/trees/redblacktree"
)

// OrderBook 包含买卖两侧的红黑树订单簿，以及订单 ID 索引。
//
// 红黑树 key = *big.Rat（价格），比较函数决定排列方向：
//
//	bids：降序（最高价在最左端，即 best bid）
//	asks：升序（最低价在最左端，即 best ask）
type OrderBook struct {
	mu   sync.Mutex
	bids *rbtree.Tree // key=price(*big.Rat), value=*PriceLevel
	asks *rbtree.Tree // key=price(*big.Rat), value=*PriceLevel

	// orderIndex 通过 orderID 快速定位一条挂单
	orderIndex map[string]*BookOrder
}

// NewOrderBook 创建一个空订单簿。
func NewOrderBook() *OrderBook {
	return &OrderBook{
		bids:       rbtree.NewWith(bidComparator),
		asks:       rbtree.NewWith(askComparator),
		orderIndex: make(map[string]*BookOrder),
	}
}

// Add 将新订单加入对应方向的订单簿。
func (ob *OrderBook) Add(bo *BookOrder) {
	ob.mu.Lock()
	defer ob.mu.Unlock()

	tree := ob.treeFor(bo.Order.IsBuy())
	price := bo.Order.Price()

	node, found := tree.Get(price)
	var level *PriceLevel
	if found {
		level = node.(*PriceLevel)
	} else {
		level = &PriceLevel{Price: price}
		tree.Put(price, level)
	}
	level.Push(bo)
	ob.orderIndex[bo.OrderID] = bo
}

// Cancel 撤销指定 orderID 的挂单（从队列中标记移除）。
// 实际删除发生在撮合时跳过 Remaining==0 的条目。
func (ob *OrderBook) Cancel(orderID string) bool {
	ob.mu.Lock()
	defer ob.mu.Unlock()

	bo, ok := ob.orderIndex[orderID]
	if !ok {
		return false
	}
	// 将 Remaining 置零，撮合循环会自动跳过
	bo.Remaining = big.NewInt(0)
	delete(ob.orderIndex, orderID)
	return true
}

// BestBid 返回当前最优买价层（加锁，只读）。
func (ob *OrderBook) BestBid() *PriceLevel {
	ob.mu.Lock()
	defer ob.mu.Unlock()
	return ob.bestLevel(ob.bids)
}

// BestAsk 返回当前最优卖价层（加锁，只读）。
func (ob *OrderBook) BestAsk() *PriceLevel {
	ob.mu.Lock()
	defer ob.mu.Unlock()
	return ob.bestLevel(ob.asks)
}

// ─────────────────────────────────────────
// 内部辅助
// ─────────────────────────────────────────

func (ob *OrderBook) treeFor(isBuy bool) *rbtree.Tree {
	if isBuy {
		return ob.bids
	}
	return ob.asks
}

// bestLevel 返回红黑树最左节点的 PriceLevel（best price）。
func (ob *OrderBook) bestLevel(tree *rbtree.Tree) *PriceLevel {
	if tree.Empty() {
		return nil
	}
	node := tree.Left()
	level := node.Value.(*PriceLevel)
	// 清理已全部取消/成交的价格层
	for level.Empty() {
		tree.Remove(node.Key)
		if tree.Empty() {
			return nil
		}
		node = tree.Left()
		level = node.Value.(*PriceLevel)
	}
	return level
}

// removeOrderFromIndex 从索引中清理
func (ob *OrderBook) removeOrderFromIndex(orderID string) {
	delete(ob.orderIndex, orderID)
}

// ─────────────────────────────────────────
// 比较函数（红黑树 key）
// ─────────────────────────────────────────

// bidComparator 买方降序：最高价格在最左端。
func bidComparator(a, b interface{}) int {
	ra := a.(*big.Rat)
	rb := b.(*big.Rat)
	return rb.Cmp(ra) // 反转：rb > ra 时返回正数 → 大的排左边
}

// askComparator 卖方升序：最低价格在最左端。
func askComparator(a, b interface{}) int {
	ra := a.(*big.Rat)
	rb := b.(*big.Rat)
	return ra.Cmp(rb)
}
