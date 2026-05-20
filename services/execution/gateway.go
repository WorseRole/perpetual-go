// Package execution 实现执行网关。
//
// 职责：
//  1. 消费 Kafka(perpetual.fills.pending)
//  2. 按时间窗口 + 最大腿数聚合批次（可选，本实现为逐笔提交简化版）
//  3. 调用 Perpetual.trade(tradeData) 上链
//  4. 等待 receipt，发布结果到 perpetual.fills.confirmed
package main

import (
	"context"
	"encoding/json"
	"time"

	"github.com/segmentio/kafka-go"
	"go.uber.org/zap"

	"github.com/metanode/perpetual-go/config"
	"github.com/metanode/perpetual-go/pkg/chain"
	ptypes "github.com/metanode/perpetual-go/pkg/types"
)

// Gateway 执行网关
type Gateway struct {
	perpClient    *chain.PerpClient
	fillReader    *kafka.Reader
	confirmWriter *kafka.Writer
	cfg           *config.Config
	log           *zap.Logger
}

// NewGateway 创建执行网关
func NewGateway(
	perpClient *chain.PerpClient,
	fillReader *kafka.Reader,
	confirmWriter *kafka.Writer,
	cfg *config.Config,
	log *zap.Logger,
) *Gateway {
	return &Gateway{
		perpClient:    perpClient,
		fillReader:    fillReader,
		confirmWriter: confirmWriter,
		cfg:           cfg,
		log:           log,
	}
}

// Run 启动执行循环（阻塞）
func (g *Gateway) Run(ctx context.Context) error {
	for {
		m, err := g.fillReader.ReadMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			g.log.Warn("fill reader error", zap.Error(err))
			time.Sleep(2 * time.Second)
			continue
		}

		var msg ptypes.MsgPendingFill
		if err := json.Unmarshal(m.Value, &msg); err != nil {
			g.log.Warn("unmarshal fill msg", zap.Error(err))
			continue
		}

		go g.processFill(ctx, msg)
	}
}

// Close 释放资源
func (g *Gateway) Close() {
	_ = g.fillReader.Close()
	_ = g.confirmWriter.Close()
}

// ─────────────────────────────────────────
// 内部
// ─────────────────────────────────────────

func (g *Gateway) processFill(ctx context.Context, msg ptypes.MsgPendingFill) {
	log := g.log.With(zap.String("fill_id", msg.FillID))

	// 1. 提交交易
	txHash, err := g.perpClient.Trade(
		ctx,
		&msg.Fill,
		g.cfg.Ethereum.ExecutorPrivKey,
		g.cfg.Execution.MaxGasPriceGwei,
	)

	result := ptypes.MsgFillResult{FillID: msg.FillID}

	if err != nil {
		log.Error("trade tx failed", zap.Error(err))
		result.Success = false
		result.ErrMsg = err.Error()
		g.publishResult(ctx, result)
		return
	}
	result.TxHash = txHash.Hex()
	log.Info("trade tx submitted", zap.String("tx_hash", txHash.Hex()))

	// 2. 等待 receipt
	receipt, err := g.perpClient.WaitForReceipt(
		ctx,
		txHash,
		g.cfg.Execution.ConfirmTimeoutSec,
	)
	if err != nil {
		log.Error("wait receipt failed", zap.Error(err))
		result.Success = false
		result.ErrMsg = err.Error()
	} else {
		log.Info("trade confirmed",
			zap.String("tx_hash", txHash.Hex()),
			zap.Uint64("block", receipt.BlockNumber.Uint64()),
		)
		result.Success = true
	}

	g.publishResult(ctx, result)
}

func (g *Gateway) publishResult(ctx context.Context, result ptypes.MsgFillResult) {
	data, err := json.Marshal(result)
	if err != nil {
		g.log.Error("marshal fill result", zap.Error(err))
		return
	}
	pubCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := g.confirmWriter.WriteMessages(pubCtx, kafka.Message{
		Key:   []byte(result.FillID),
		Value: data,
	}); err != nil {
		g.log.Error("publish fill result", zap.String("fill_id", result.FillID), zap.Error(err))
	}
}
