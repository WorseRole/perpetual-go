// Package types 定义与合约完全对应的核心数据结构。
//
// 对照合约：
//
//	src/libraries/Types.sol → Order struct
//	src/interfaces/IDealer.sol → approveTrade 的 tradeData 格式
package types

import (
	"math/big"
	"time"

	"github.com/ethereum/go-ethereum/common"
)

// ─────────────────────────────────────────
// 合约侧类型（镜像 Solidity Types.Order）
// ─────────────────────────────────────────

// Order 对应 Types.Order，字段精度与合约一一对应。
//
// 方向约定（与合约一致）：
//
//	多头（买入）：PaperAmount > 0, CreditAmount < 0
//	空头（卖出）：PaperAmount < 0, CreditAmount > 0
//
// 价格（USDC per 单位 paper）= |CreditAmount| / |PaperAmount|
type Order struct {
	Perp         common.Address // 目标永续合约地址
	Signer       common.Address // 订单签名者（交易者）
	PaperAmount  *big.Int       // int128，仓位数量
	CreditAmount *big.Int       // int128，资金数量
	Info         [32]byte       // 打包的附加信息，见 info.go
}

// IsBuy 返回此订单是否为买单（做多）
func (o *Order) IsBuy() bool { return o.PaperAmount.Sign() > 0 }

// Price 返回订单隐含的限价（big.Rat，单位 credit/paper）
// 结果始终为正数，与方向无关。
func (o *Order) Price() *big.Rat {
	paper := new(big.Int).Abs(o.PaperAmount)
	credit := new(big.Int).Abs(o.CreditAmount)
	return new(big.Rat).SetFrac(credit, paper)
}

// ─────────────────────────────────────────
// 撮合结果
// ─────────────────────────────────────────

// Fill 表示一次成功的撮合结果，即一个 taker 与若干 maker 的匹配。
// 撮合引擎产出 Fill，执行网关将其转换为 tradeData 调用合约。
type Fill struct {
	// 成交时间
	Timestamp time.Time
	// orderList[0] 是 taker，其余是 maker（按 signer 地址升序排列）
	Orders []Order
	// 每个订单实际成交的 paper 数量（绝对值）
	MatchPaperAmounts []*big.Int
	// 各方的原始签名（长度与 Orders 一致）
	Signatures [][]byte
}

// ─────────────────────────────────────────
// Kafka 消息体定义
// ─────────────────────────────────────────

// MsgNewOrder 订单服务 → 撮合引擎
type MsgNewOrder struct {
	// 幂等 ID，由订单服务生成
	OrderID string `json:"order_id"`
	// 签名后的订单（hex 编码字段）
	PerpHex         string `json:"perp"`
	SignerHex       string `json:"signer"`
	PaperAmountHex  string `json:"paper_amount"`
	CreditAmountHex string `json:"credit_amount"`
	InfoHex         string `json:"info"`
	// EIP-712 签名（hex，65 bytes：r+s+v）
	SignatureHex string `json:"signature"`
}

// MsgCancelOrder 订单服务 → 撮合引擎
type MsgCancelOrder struct {
	OrderID   string `json:"order_id"`
	SignerHex string `json:"signer"`
}

// MsgPendingFill 撮合引擎 → 执行网关
type MsgPendingFill struct {
	FillID string `json:"fill_id"`
	Fill   Fill   `json:"fill"`
}

// MsgFillResult 执行网关 → 账务/行情
type MsgFillResult struct {
	FillID  string `json:"fill_id"`
	TxHash  string `json:"tx_hash"`
	Success bool   `json:"success"`
	// 失败原因
	ErrMsg string `json:"err_msg,omitempty"`
}
