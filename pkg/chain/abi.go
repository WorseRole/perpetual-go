// Package chain 提供 ABI 编解码及 tradeData 打包功能。
//
// tradeData 格式（对应合约 MetaNodeExternal.approveTrade 的解码逻辑）：
//
//	abi.encode(Types.Order[], bytes[], uint256[])
//	  orderList[0]        = Taker
//	  orderList[1..n]     = Makers（按 signer 地址升序排列）
//	  matchPaperAmount[i] = 实际成交的 paper 数量（uint256，>0）
package chain

import (
	"fmt"
	"math/big"
	"strings"

	"github.com/ethereum/go-ethereum/accounts/abi"
	"github.com/ethereum/go-ethereum/common"
	"github.com/metanode/perpetual-go/pkg/types"
)

// tradeDataABIJSON 描述 trade(bytes tradeData) 内部 tradeData 的结构。
// 我们只用 Inputs.Pack 来做 abi.encode，不需要函数选择器。
const tradeDataABIJSON = `[{
	"name": "encodeTradeData",
	"type": "function",
	"inputs": [
		{
			"name": "orderList",
			"type": "tuple[]",
			"components": [
				{"name": "perp",         "type": "address"},
				{"name": "signer",       "type": "address"},
				{"name": "paperAmount",  "type": "int128"},
				{"name": "creditAmount", "type": "int128"},
				{"name": "info",         "type": "bytes32"}
			]
		},
		{"name": "signatureList",    "type": "bytes[]"},
		{"name": "matchPaperAmount", "type": "uint256[]"}
	],
	"outputs": []
}]`

// perpetualABIJSON Perpetual.trade(bytes) 的完整 ABI（只含 trade 方法）
const perpetualABIJSON = `[{
	"name": "trade",
	"type": "function",
	"inputs": [{"name": "tradeData", "type": "bytes"}],
	"outputs": []
}]`

// abiOrder 对应合约 Types.Order 的 Go 结构体（供 ABI 编码使用）
type abiOrder struct {
	Perp         common.Address `abi:"perp"`
	Signer       common.Address `abi:"signer"`
	PaperAmount  *big.Int       `abi:"paperAmount"`
	CreditAmount *big.Int       `abi:"creditAmount"`
	Info         [32]byte       `abi:"info"`
}

var (
	tradeDataABI abi.ABI
	perpetualABI abi.ABI
)

func init() {
	var err error
	tradeDataABI, err = abi.JSON(strings.NewReader(tradeDataABIJSON))
	if err != nil {
		panic(fmt.Sprintf("chain: parse tradeDataABI: %v", err))
	}
	perpetualABI, err = abi.JSON(strings.NewReader(perpetualABIJSON))
	if err != nil {
		panic(fmt.Sprintf("chain: parse perpetualABI: %v", err))
	}
}

// EncodeTradeData 将撮合结果编码为链上 tradeData（abi.encode 格式）。
//
// 参数：
//   - orders: 订单列表，orders[0] 为 taker，其余为 maker（升序）
//   - sigs: 每个订单的 EIP-712 签名（65 bytes each）
//   - matchPaperAmounts: 每个订单实际成交的 paper 数量（uint256，正值）
func EncodeTradeData(orders []types.Order, sigs [][]byte, matchPaperAmounts []*big.Int) ([]byte, error) {
	if len(orders) == 0 {
		return nil, fmt.Errorf("chain: orders list is empty")
	}
	if len(orders) != len(sigs) || len(orders) != len(matchPaperAmounts) {
		return nil, fmt.Errorf("chain: slice length mismatch: orders=%d sigs=%d amounts=%d",
			len(orders), len(sigs), len(matchPaperAmounts))
	}

	// 转换为 abiOrder
	abiOrders := make([]abiOrder, len(orders))
	for i, o := range orders {
		abiOrders[i] = abiOrder{
			Perp:         o.Perp,
			Signer:       o.Signer,
			PaperAmount:  o.PaperAmount,
			CreditAmount: o.CreditAmount,
			Info:         o.Info,
		}
	}

	// 签名列表转为 [][]byte（已经是，类型一致）
	data, err := tradeDataABI.Methods["encodeTradeData"].Inputs.Pack(
		abiOrders,
		sigs,
		matchPaperAmounts,
	)
	if err != nil {
		return nil, fmt.Errorf("chain: encode tradeData: %w", err)
	}
	return data, nil
}

// EncodeTradeTx 将 tradeData 进一步编码为 Perpetual.trade(bytes) 的完整 calldata。
func EncodeTradeTx(tradeData []byte) ([]byte, error) {
	calldata, err := perpetualABI.Pack("trade", tradeData)
	if err != nil {
		return nil, fmt.Errorf("chain: encode trade calldata: %w", err)
	}
	return calldata, nil
}
