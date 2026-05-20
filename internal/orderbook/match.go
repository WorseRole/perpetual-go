package orderbook

import (
	"math/big"
	"sort"
	"time"

	rbt "github.com/emirpasic/gods/trees/redblacktree"
	"github.com/metanode/perpetual-go/pkg/types"
)

// MatchResult 表示一次 taker 发起的撮合结果。
type MatchResult struct {
	// Taker 原始挂单
	Taker *BookOrder
	// Legs 每条成交腿（一个 maker 和成交量）
	Legs []MatchLeg
}

// MatchLeg 一条成交腿（一个 maker）
type MatchLeg struct {
	Maker       *BookOrder
	PaperAmount *big.Int // 本腿成交的 paper 数量（正值）
}

// ToFill 将 MatchResult 转换为链上提交格式 types.Fill。
//
// 合约要求：
//
//	orderList[0]    = Taker
//	orderList[1..n] = Makers，按 signer 地址升序排列
//	matchPaperAmount[i] = 各方实际成交的 paper 数量（与 paper 符号无关，均为正值）
func (r *MatchResult) ToFill() types.Fill {
	// 对 Legs 按 maker signer 地址升序排列
	legs := make([]MatchLeg, len(r.Legs))
	copy(legs, r.Legs)
	sort.Slice(legs, func(i, j int) bool {
		return legs[i].Maker.Order.Signer.Hex() < legs[j].Maker.Order.Signer.Hex()
	})

	n := 1 + len(legs)
	orders := make([]types.Order, n)
	sigs := make([][]byte, n)
	amounts := make([]*big.Int, n)

	// Taker
	orders[0] = r.Taker.Order
	sigs[0] = r.Taker.Signature
	takerPaper := big.NewInt(0)
	for _, leg := range legs {
		takerPaper.Add(takerPaper, leg.PaperAmount)
	}
	amounts[0] = new(big.Int).Set(takerPaper)

	// Makers
	for i, leg := range legs {
		orders[i+1] = leg.Maker.Order
		sigs[i+1] = leg.Maker.Signature
		amounts[i+1] = new(big.Int).Set(leg.PaperAmount)
	}

	return types.Fill{
		Timestamp:         time.Now(),
		Orders:            orders,
		MatchPaperAmounts: amounts,
		Signatures:        sigs,
	}
}

// Match 尝试将 taker 与订单簿中的挂单撮合。
//
// 撮合规则（对应合约 Trading._priceMatchCheck）：
//
//	taker 买入（paperAmount > 0）：maker 卖出价格 <= taker 出价，以 maker 价格成交
//	taker 卖出（paperAmount < 0）：maker 买入价格 >= taker 出价，以 maker 价格成交
//
// 撮合完成条件：taker 全部成交，或对手方无合适挂单。
func (ob *OrderBook) Match(taker *BookOrder) *MatchResult {
	ob.mu.Lock()
	defer ob.mu.Unlock()

	result := &MatchResult{Taker: taker}
	takerRemaining := new(big.Int).Set(taker.Remaining)
	takerPrice := taker.Order.Price() // big.Rat，始终正数

	var counterTree *rbt.Tree
	if taker.Order.IsBuy() {
		counterTree = ob.asks // 买入，对手方是 asks
	} else {
		counterTree = ob.bids // 卖出，对手方是 bids
	}

	for takerRemaining.Sign() > 0 && !counterTree.Empty() {
		bestNode := counterTree.Left()
		level := bestNode.Value.(*PriceLevel)

		// 清理已空的价格层
		for level.Empty() {
			counterTree.Remove(bestNode.Key)
			if counterTree.Empty() {
				goto done
			}
			bestNode = counterTree.Left()
			level = bestNode.Value.(*PriceLevel)
		}

		makerPrice := level.Price

		// 价格检查：
		//   买单（taker）: makerPrice（ask） <= takerPrice（bid）才能撮合
		//   卖单（taker）: makerPrice（bid）>= takerPrice（ask）才能撮合
		if taker.Order.IsBuy() {
			if makerPrice.Cmp(takerPrice) > 0 {
				break // ask 比 taker 出价高，无法撮合
			}
		} else {
			if makerPrice.Cmp(takerPrice) < 0 {
				break // bid 比 taker 要价低，无法撮合
			}
		}

		// 与队头 maker 撮合
		maker := level.Front()
		if maker == nil || maker.Remaining.Sign() == 0 {
			level.PopFront()
			if maker != nil {
				ob.removeOrderFromIndex(maker.OrderID)
			}
			if level.Empty() {
				counterTree.Remove(bestNode.Key)
			}
			continue
		}

		// 本腿成交量 = min(takerRemaining, makerRemaining)
		fillQty := new(big.Int)
		if takerRemaining.Cmp(maker.Remaining) <= 0 {
			fillQty.Set(takerRemaining)
		} else {
			fillQty.Set(maker.Remaining)
		}

		takerRemaining.Sub(takerRemaining, fillQty)
		maker.Remaining.Sub(maker.Remaining, fillQty)

		result.Legs = append(result.Legs, MatchLeg{
			Maker:       maker,
			PaperAmount: new(big.Int).Set(fillQty),
		})

		// maker 全部成交，弹出队头
		if maker.Remaining.Sign() == 0 {
			level.PopFront()
			ob.removeOrderFromIndex(maker.OrderID)
			if level.Empty() {
				counterTree.Remove(bestNode.Key)
			}
		}
	}

done:
	taker.Remaining.Set(takerRemaining)
	return result
}

// rbtree 包没有直接暴露 Tree 类型名，这里通过 import alias 处理
