// Package order 提供订单接入 HTTP 服务。
//
// 功能：
//   - POST /v1/order   接收已签名订单，验证后发布到 Kafka
//   - DELETE /v1/order 接收撤单请求，发布到 Kafka
//   - GET /v1/health   健康检查
package main

import (
	"context"
	"encoding/hex"
	"fmt"
	"math/big"
	"net/http"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/segmentio/kafka-go"
	"go.uber.org/zap"

	"github.com/metanode/perpetual-go/pkg/eip712"
	ptypes "github.com/metanode/perpetual-go/pkg/types"

	"encoding/json"

	"github.com/ethereum/go-ethereum/common"
)

// Handler 订单服务的 HTTP 处理器
type Handler struct {
	signer       *eip712.Signer
	orderWriter  *kafka.Writer
	cancelWriter *kafka.Writer
	log          *zap.Logger
}

// NewHandler 创建 Handler
func NewHandler(signer *eip712.Signer, orderWriter, cancelWriter *kafka.Writer, log *zap.Logger) *Handler {
	return &Handler{
		signer:       signer,
		orderWriter:  orderWriter,
		cancelWriter: cancelWriter,
		log:          log,
	}
}

// RegisterRoutes 注册路由到 gin Engine
func (h *Handler) RegisterRoutes(r *gin.Engine) {
	v1 := r.Group("/v1")
	v1.POST("/order", h.submitOrder)
	v1.DELETE("/order", h.cancelOrder)
	v1.GET("/health", func(c *gin.Context) { c.JSON(http.StatusOK, gin.H{"status": "ok"}) })
}

// ─────────────────────────────────────────
// 请求/响应 DTO
// ─────────────────────────────────────────

// SubmitOrderReq 提交订单请求体
type SubmitOrderReq struct {
	// Perp 永续合约地址（0x 前缀 hex），标识该订单归属的交易对合约
	Perp string `json:"perp" binding:"required"`

	// Signer 订单签名人的以太坊地址（0x 前缀 hex），即实际持仓的交易者地址，
	// 合约通过 EIP-712 签名验证该地址的授权
	Signer string `json:"signer" binding:"required"`

	// PaperAmount 期望成交的 paper 数量，十进制整数字符串（可含负号）。
	// 正数表示买入（做多），负数表示卖出（做空），精度由合约定义
	PaperAmount string `json:"paper_amount" binding:"required"`

	// CreditAmount 订单愿意支付/接收的 credit 数量，十进制整数字符串（可含负号）。
	// 与 PaperAmount 共同决定成交价格，credit/paper 的比值即为订单限价
	CreditAmount string `json:"credit_amount" binding:"required"`

	// Info 32 字节的订单元数据，0x 前缀 hex 编码（64 个十六进制字符）。
	// 低位字节编码过期时间、订单类型等标志位，由合约 Trading.sol 解析
	Info string `json:"info" binding:"required"`

	// Signature 对订单的 EIP-712 签名，0x 前缀 hex 编码（65 字节：R‖S‖V，V=27/28）。
	// 服务端通过 eip712.Verify 验证签名者与 Signer 字段一致后才会入队
	Signature string `json:"signature" binding:"required"`
}

// CancelOrderReq 撤单请求体
type CancelOrderReq struct {
	// OrderID 待撤销订单的唯一标识，由提交订单时服务端返回的 UUID 字符串。
	// 用于在撮合引擎的订单簿中定位并删除对应的挂单
	OrderID string `json:"order_id" binding:"required"`

	// Signer 发起撤单的交易者地址（0x 前缀 hex），必须与原订单的 Signer 一致。
	// 用于鉴权，防止他人恶意撤销不属于自己的订单
	Signer string `json:"signer" binding:"required"`
}

// ─────────────────────────────────────────
// 处理函数
// ─────────────────────────────────────────

func (h *Handler) submitOrder(c *gin.Context) {
	var req SubmitOrderReq
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}

	// 解析订单字段
	order, err := parseOrder(req)
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}

	// 验证 EIP-712 签名
	sigBytes, err := hexToBytes(req.Signature)
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid signature hex"})
		return
	}
	if _, err := h.signer.Verify(order, sigBytes); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": fmt.Sprintf("signature invalid: %v", err)})
		return
	}

	// 检查过期
	if ptypes.IsExpired(order.Info) {
		c.JSON(http.StatusBadRequest, gin.H{"error": "order expired"})
		return
	}

	// 生成幂等 ID
	orderID := uuid.NewString()

	// 构造 Kafka 消息
	msg := ptypes.MsgNewOrder{
		OrderID:         orderID,
		PerpHex:         order.Perp.Hex(),
		SignerHex:       order.Signer.Hex(),
		PaperAmountHex:  order.PaperAmount.String(),
		CreditAmountHex: order.CreditAmount.String(),
		InfoHex:         hex.EncodeToString(order.Info[:]),
		SignatureHex:    req.Signature,
	}
	msgBytes, _ := json.Marshal(msg)

	ctx, cancel := context.WithTimeout(c.Request.Context(), 5*time.Second)
	defer cancel()

	if err := h.orderWriter.WriteMessages(ctx, kafka.Message{
		Key:   []byte(orderID),
		Value: msgBytes,
	}); err != nil {
		h.log.Error("kafka write order failed", zap.Error(err))
		c.JSON(http.StatusInternalServerError, gin.H{"error": "failed to enqueue order"})
		return
	}

	h.log.Info("order submitted", zap.String("order_id", orderID), zap.String("signer", order.Signer.Hex()))
	c.JSON(http.StatusOK, gin.H{"order_id": orderID})
}

func (h *Handler) cancelOrder(c *gin.Context) {
	var req CancelOrderReq
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}

	msg := ptypes.MsgCancelOrder{
		OrderID:   req.OrderID,
		SignerHex: req.Signer,
	}
	msgBytes, _ := json.Marshal(msg)

	ctx, cancel := context.WithTimeout(c.Request.Context(), 5*time.Second)
	defer cancel()

	if err := h.cancelWriter.WriteMessages(ctx, kafka.Message{
		Key:   []byte(req.OrderID),
		Value: msgBytes,
	}); err != nil {
		h.log.Error("kafka write cancel failed", zap.Error(err))
		c.JSON(http.StatusInternalServerError, gin.H{"error": "failed to enqueue cancel"})
		return
	}

	c.JSON(http.StatusOK, gin.H{"status": "cancel_queued"})
}

// ─────────────────────────────────────────
// 辅助解析
// ─────────────────────────────────────────

func parseOrder(req SubmitOrderReq) (*ptypes.Order, error) {
	perp := common.HexToAddress(req.Perp)
	signer := common.HexToAddress(req.Signer)

	paper, ok := new(big.Int).SetString(req.PaperAmount, 10)
	if !ok {
		return nil, fmt.Errorf("invalid paper_amount: %s", req.PaperAmount)
	}
	credit, ok := new(big.Int).SetString(req.CreditAmount, 10)
	if !ok {
		return nil, fmt.Errorf("invalid credit_amount: %s", req.CreditAmount)
	}

	infoBytes, err := hexToBytes(req.Info)
	if err != nil || len(infoBytes) != 32 {
		return nil, fmt.Errorf("invalid info: must be 32-byte hex")
	}
	var info [32]byte
	copy(info[:], infoBytes)

	return &ptypes.Order{
		Perp:         perp,
		Signer:       signer,
		PaperAmount:  paper,
		CreditAmount: credit,
		Info:         info,
	}, nil
}

func hexToBytes(s string) ([]byte, error) {
	s = strings.TrimPrefix(s, "0x")
	return hex.DecodeString(s)
}
