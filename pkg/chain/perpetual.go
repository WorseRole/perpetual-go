package chain

import (
	"context"
	"fmt"
	"math/big"
	"strings"
	"time"

	"github.com/ethereum/go-ethereum"
	"github.com/ethereum/go-ethereum/accounts/abi"
	"github.com/ethereum/go-ethereum/common"
	ethtypes "github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/crypto"
	"go.uber.org/zap"

	ptypes "github.com/metanode/perpetual-go/pkg/types"
)

// perpetualContractABIJSON 完整的 Perpetual.sol ABI（精简版，只含需要调用的方法）
const perpetualContractABIJSON = `[
  {"name":"trade","type":"function","inputs":[{"name":"tradeData","type":"bytes"}],"outputs":[]},
  {"name":"liquidate","type":"function","inputs":[
    {"name":"liquidator","type":"address"},
    {"name":"liquidatedTrader","type":"address"},
    {"name":"requestPaper","type":"int256"},
    {"name":"expectCredit","type":"int256"}
  ],"outputs":[{"type":"int256"},{"type":"int256"}]},
  {"name":"balanceOf","type":"function","inputs":[{"name":"trader","type":"address"}],
    "outputs":[{"name":"paper","type":"int256"},{"name":"reducedCredit","type":"int256"}]},
  {
    "name":"OrderFilled",
    "type":"event",
    "inputs":[
      {"name":"orderHash","type":"bytes32","indexed":true},
      {"name":"trader","type":"address","indexed":true},
      {"name":"isTaker","type":"bool","indexed":false},
      {"name":"paperChange","type":"int256","indexed":false},
      {"name":"creditChange","type":"int256","indexed":false},
      {"name":"positionSerialNum","type":"uint256","indexed":false}
    ]
  }
]`

// dealerContractABIJSON MetaNodeDealer 需要调用的方法
const dealerContractABIJSON = `[
  {"name":"updateFundingRate","type":"function","inputs":[
    {"name":"perpList","type":"address[]"},
    {"name":"rateList","type":"int256[]"}
  ],"outputs":[]},
  {"name":"isSafe","type":"function","inputs":[{"name":"trader","type":"address"}],
    "outputs":[{"type":"bool"}]},
  {"name":"getTraderRisk","type":"function","inputs":[{"name":"trader","type":"address"}],
    "outputs":[
      {"name":"netValue","type":"int256"},
      {"name":"exposure","type":"uint256"},
      {"name":"initialMargin","type":"int256"},
      {"name":"maintenanceMargin","type":"int256"}
    ]}
]`

var (
	perpABI   abi.ABI
	dealerABI abi.ABI
)

func init() {
	var err error
	perpABI, err = abi.JSON(strings.NewReader(perpetualContractABIJSON))
	if err != nil {
		panic(fmt.Sprintf("chain: parse perpABI: %v", err))
	}
	dealerABI, err = abi.JSON(strings.NewReader(dealerContractABIJSON))
	if err != nil {
		panic(fmt.Sprintf("chain: parse dealerABI: %v", err))
	}
}

// PerpClient 负责与 Perpetual 和 MetaNodeDealer 合约交互。
type PerpClient struct {
	client     *Client
	perpAddr   common.Address
	dealerAddr common.Address
	chainID    *big.Int
	log        *zap.Logger
}

// NewPerpClient 创建合约客户端。
func NewPerpClient(
	client *Client,
	perpAddr, dealerAddr common.Address,
	chainID *big.Int,
	log *zap.Logger,
) *PerpClient {
	return &PerpClient{
		client:     client,
		perpAddr:   perpAddr,
		dealerAddr: dealerAddr,
		chainID:    chainID,
		log:        log,
	}
}

// Trade 打包撮合结果并调用 Perpetual.trade(tradeData)。
// 使用 executor 私钥（order sender）发送交易。
func (p *PerpClient) Trade(
	ctx context.Context,
	fill *ptypes.Fill,
	executorKey string, // hex 私钥（不含 0x 前缀）
	maxGasPriceGwei int64,
) (common.Hash, error) {
	// 1. 编码 tradeData
	tradeData, err := EncodeTradeData(fill.Orders, fill.Signatures, fill.MatchPaperAmounts)
	if err != nil {
		return common.Hash{}, fmt.Errorf("trade: encode tradeData: %w", err)
	}

	// 2. 编码 calldata
	calldata, err := EncodeTradeTx(tradeData)
	if err != nil {
		return common.Hash{}, fmt.Errorf("trade: encode calldata: %w", err)
	}

	// 3. 发送交易
	txHash, err := p.sendTx(ctx, p.perpAddr, calldata, executorKey, maxGasPriceGwei)
	if err != nil {
		return common.Hash{}, fmt.Errorf("trade: sendTx: %w", err)
	}

	p.log.Info("trade tx submitted", zap.String("txHash", txHash.Hex()))
	return txHash, nil
}

// WaitForReceipt 等待交易被打包并返回 receipt。
// 若超时或交易失败（status=0），返回错误。
func (p *PerpClient) WaitForReceipt(ctx context.Context, txHash common.Hash, timeoutSec int) (*ethtypes.Receipt, error) {
	deadline := time.Now().Add(time.Duration(timeoutSec) * time.Second)
	for {
		if time.Now().After(deadline) {
			return nil, fmt.Errorf("waitForReceipt: timeout waiting for %s", txHash.Hex())
		}
		receipt, err := p.client.Eth().TransactionReceipt(ctx, txHash)
		if err != nil {
			if err == ethereum.NotFound {
				time.Sleep(2 * time.Second)
				continue
			}
			return nil, fmt.Errorf("waitForReceipt: %w", err)
		}
		if receipt.Status == 0 {
			return receipt, fmt.Errorf("waitForReceipt: tx %s reverted", txHash.Hex())
		}
		return receipt, nil
	}
}

// UpdateFundingRate 调用 MetaNodeDealer.updateFundingRate。
func (p *PerpClient) UpdateFundingRate(
	ctx context.Context,
	perpAddrs []common.Address,
	rates []*big.Int,
	executorKey string,
	maxGasPriceGwei int64,
) (common.Hash, error) {
	calldata, err := dealerABI.Pack("updateFundingRate", perpAddrs, rates)
	if err != nil {
		return common.Hash{}, fmt.Errorf("updateFundingRate: pack: %w", err)
	}
	return p.sendTx(ctx, p.dealerAddr, calldata, executorKey, maxGasPriceGwei)
}

// IsSafe 调用 MetaNodeDealer.isSafe(trader) 视图函数。
func (p *PerpClient) IsSafe(ctx context.Context, trader common.Address) (bool, error) {
	calldata, err := dealerABI.Pack("isSafe", trader)
	if err != nil {
		return false, err
	}
	result, err := p.client.Eth().CallContract(ctx, ethereum.CallMsg{
		To:   &p.dealerAddr,
		Data: calldata,
	}, nil)
	if err != nil {
		return false, fmt.Errorf("isSafe: call: %w", err)
	}
	res, err := dealerABI.Unpack("isSafe", result)
	if err != nil {
		return false, fmt.Errorf("isSafe: unpack: %w", err)
	}
	return res[0].(bool), nil
}

// ─────────────────────────────────────────
// 内部：构造并发送交易
// ─────────────────────────────────────────

func (p *PerpClient) sendTx(
	ctx context.Context,
	to common.Address,
	calldata []byte,
	hexPrivKey string,
	maxGasPriceGwei int64,
) (common.Hash, error) {
	privKey, err := crypto.HexToECDSA(hexPrivKey)
	if err != nil {
		return common.Hash{}, fmt.Errorf("sendTx: invalid private key: %w", err)
	}
	from := crypto.PubkeyToAddress(privKey.PublicKey)

	nonce, err := p.client.Eth().PendingNonceAt(ctx, from)
	if err != nil {
		return common.Hash{}, fmt.Errorf("sendTx: nonce: %w", err)
	}

	gasPrice, err := p.client.Eth().SuggestGasPrice(ctx)
	if err != nil {
		return common.Hash{}, fmt.Errorf("sendTx: gas price: %w", err)
	}
	// 上限保护
	maxGas := new(big.Int).Mul(big.NewInt(maxGasPriceGwei), big.NewInt(1e9))
	if gasPrice.Cmp(maxGas) > 0 {
		return common.Hash{}, fmt.Errorf("sendTx: gas price %s exceeds limit %s", gasPrice, maxGas)
	}

	gasLimit, err := p.client.Eth().EstimateGas(ctx, ethereum.CallMsg{
		From: from,
		To:   &to,
		Data: calldata,
	})
	if err != nil {
		return common.Hash{}, fmt.Errorf("sendTx: estimate gas: %w", err)
	}
	// 额外 20% 余量
	gasLimit = gasLimit * 120 / 100

	tx := ethtypes.NewTransaction(nonce, to, big.NewInt(0), gasLimit, gasPrice, calldata)

	signer := ethtypes.NewEIP155Signer(p.chainID)
	signedTx, err := ethtypes.SignTx(tx, signer, privKey)
	if err != nil {
		return common.Hash{}, fmt.Errorf("sendTx: sign tx: %w", err)
	}

	if err := p.client.Eth().SendTransaction(ctx, signedTx); err != nil {
		return common.Hash{}, fmt.Errorf("sendTx: send: %w", err)
	}

	return signedTx.Hash(), nil
}
