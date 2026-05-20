// Package matching 实现撮合引擎。
//
// 数据流：
//
//	Kafka(perpetual.orders.new) → 内存订单簿(红黑树) → WAL → Kafka(perpetual.fills.pending)
//	Kafka(perpetual.orders.cancel) → 订单簿 Cancel
package main

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math/big"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/segmentio/kafka-go"
	"go.uber.org/zap"

	"github.com/ethereum/go-ethereum/common"
	"github.com/metanode/perpetual-go/internal/orderbook"
	"github.com/metanode/perpetual-go/internal/wal"
	ptypes "github.com/metanode/perpetual-go/pkg/types"
)

// Engine 撮合引擎
type Engine struct {
	// 按 perp 地址分别维护订单簿
	books map[common.Address]*orderbook.OrderBook

	wal          *wal.WAL
	orderReader  *kafka.Reader
	cancelReader *kafka.Reader
	fillWriter   *kafka.Writer

	log *zap.Logger
}

// NewEngine 创建撮合引擎
func NewEngine(
	walPath string,
	orderReader, cancelReader *kafka.Reader,
	fillWriter *kafka.Writer,
	log *zap.Logger,
) (*Engine, error) {
	w, err := wal.Open(walPath)
	if err != nil {
		return nil, fmt.Errorf("matching: open wal: %w", err)
	}
	e := &Engine{
		books:        make(map[common.Address]*orderbook.OrderBook),
		wal:          w,
		orderReader:  orderReader,
		cancelReader: cancelReader,
		fillWriter:   fillWriter,
		log:          log,
	}
	return e, nil
}

// Recover 从 WAL 恢复内存状态（重启时调用）
func (e *Engine) Recover() error {
	n, err := e.wal.Recover(func(rec wal.Record) error {
		switch rec.Type {
		case wal.RecordTypeOrder:
			var msg ptypes.MsgNewOrder
			if err := json.Unmarshal(rec.Payload, &msg); err != nil {
				return err
			}
			bo, err := msgToBookOrder(msg)
			if err != nil {
				return err
			}
			e.bookFor(bo.Order.Perp).Add(bo)
		case wal.RecordTypeCancel:
			var msg ptypes.MsgCancelOrder
			if err := json.Unmarshal(rec.Payload, &msg); err != nil {
				return err
			}
			// 遍历所有订单簿撤单
			for _, book := range e.books {
				book.Cancel(msg.OrderID)
			}
		}
		return nil
	})
	e.log.Info("WAL recovery done", zap.Int("records", n))
	return err
}

// Run 启动撮合循环（阻塞，直到 ctx 取消）
func (e *Engine) Run(ctx context.Context) error {
	orderCh := make(chan ptypes.MsgNewOrder, 512)
	cancelCh := make(chan ptypes.MsgCancelOrder, 128)

	// 独立 goroutine 读取 Kafka 订单消息
	go func() {
		for {
			m, err := e.orderReader.ReadMessage(ctx)
			if err != nil {
				if ctx.Err() != nil {
					return
				}
				e.log.Warn("order reader error", zap.Error(err))
				time.Sleep(time.Second)
				continue
			}
			var msg ptypes.MsgNewOrder
			if err := json.Unmarshal(m.Value, &msg); err != nil {
				e.log.Warn("unmarshal order msg", zap.Error(err))
				continue
			}
			orderCh <- msg
		}
	}()

	// 独立 goroutine 读取 Kafka 撤单消息
	go func() {
		for {
			m, err := e.cancelReader.ReadMessage(ctx)
			if err != nil {
				if ctx.Err() != nil {
					return
				}
				e.log.Warn("cancel reader error", zap.Error(err))
				time.Sleep(time.Second)
				continue
			}
			var msg ptypes.MsgCancelOrder
			if err := json.Unmarshal(m.Value, &msg); err != nil {
				e.log.Warn("unmarshal cancel msg", zap.Error(err))
				continue
			}
			cancelCh <- msg
		}
	}()

	for {
		select {
		case <-ctx.Done():
			_ = e.wal.Sync()
			return ctx.Err()

		case msg := <-cancelCh:
			e.handleCancel(ctx, msg)

		case msg := <-orderCh:
			e.handleOrder(ctx, msg)
		}
	}
}

// Close 释放资源
func (e *Engine) Close() {
	_ = e.wal.Close()
	_ = e.orderReader.Close()
	_ = e.cancelReader.Close()
	_ = e.fillWriter.Close()
}

// ─────────────────────────────────────────
// 内部处理
// ─────────────────────────────────────────

func (e *Engine) handleOrder(ctx context.Context, msg ptypes.MsgNewOrder) {
	// 1. 写 WAL（先写日志再改状态）
	if _, err := e.wal.Append(wal.RecordTypeOrder, msg); err != nil {
		e.log.Error("wal append order", zap.Error(err))
		return
	}

	// 2. 解析为 BookOrder
	bo, err := msgToBookOrder(msg)
	if err != nil {
		e.log.Warn("parse order msg", zap.Error(err))
		return
	}

	// 3. 撮合
	book := e.bookFor(bo.Order.Perp)
	result := book.Match(bo)

	if len(result.Legs) > 0 {
		// 4. 有成交 → 写 WAL FILL 记录
		fill := result.ToFill()
		fillMsg := ptypes.MsgPendingFill{
			FillID: uuid.NewString(),
			Fill:   fill,
		}
		if _, err := e.wal.Append(wal.RecordTypeFill, fillMsg); err != nil {
			e.log.Error("wal append fill", zap.Error(err))
		}

		// 5. 发布到执行网关
		e.publishFill(ctx, fillMsg)
	}

	// 6. 若 taker 未全部成交，将剩余部分挂入订单簿
	if bo.Remaining.Sign() > 0 {
		book.Add(bo)
	}

	e.log.Info("order processed",
		zap.String("order_id", msg.OrderID),
		zap.Int("legs", len(result.Legs)),
		zap.String("remaining", bo.Remaining.String()),
	)
}

func (e *Engine) handleCancel(ctx context.Context, msg ptypes.MsgCancelOrder) {
	if _, err := e.wal.Append(wal.RecordTypeCancel, msg); err != nil {
		e.log.Error("wal append cancel", zap.Error(err))
	}
	for _, book := range e.books {
		if book.Cancel(msg.OrderID) {
			break
		}
	}
}

func (e *Engine) publishFill(ctx context.Context, msg ptypes.MsgPendingFill) {
	data, err := json.Marshal(msg)
	if err != nil {
		e.log.Error("marshal fill msg", zap.Error(err))
		return
	}
	pubCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := e.fillWriter.WriteMessages(pubCtx, kafka.Message{
		Key:   []byte(msg.FillID),
		Value: data,
	}); err != nil {
		e.log.Error("publish fill failed", zap.String("fill_id", msg.FillID), zap.Error(err))
	}
}

// bookFor 根据 perp 地址获取或创建对应的订单簿
func (e *Engine) bookFor(perp common.Address) *orderbook.OrderBook {
	if b, ok := e.books[perp]; ok {
		return b
	}
	b := orderbook.NewOrderBook()
	e.books[perp] = b
	return b
}

// ─────────────────────────────────────────
// 解析辅助
// ─────────────────────────────────────────

func msgToBookOrder(msg ptypes.MsgNewOrder) (*orderbook.BookOrder, error) {
	perp := common.HexToAddress(msg.PerpHex)
	signer := common.HexToAddress(msg.SignerHex)

	paper, ok := new(big.Int).SetString(msg.PaperAmountHex, 10)
	if !ok {
		return nil, fmt.Errorf("invalid paper_amount: %s", msg.PaperAmountHex)
	}
	credit, ok := new(big.Int).SetString(msg.CreditAmountHex, 10)
	if !ok {
		return nil, fmt.Errorf("invalid credit_amount: %s", msg.CreditAmountHex)
	}

	infoBytes, err := hex.DecodeString(strings.TrimPrefix(msg.InfoHex, "0x"))
	if err != nil || len(infoBytes) != 32 {
		return nil, fmt.Errorf("invalid info")
	}
	var info [32]byte
	copy(info[:], infoBytes)

	sigBytes, err := hex.DecodeString(strings.TrimPrefix(msg.SignatureHex, "0x"))
	if err != nil {
		return nil, fmt.Errorf("invalid signature")
	}

	paperAbs := new(big.Int).Abs(paper)

	return &orderbook.BookOrder{
		OrderID: msg.OrderID,
		Order: ptypes.Order{
			Perp:         perp,
			Signer:       signer,
			PaperAmount:  paper,
			CreditAmount: credit,
			Info:         info,
		},
		Signature: sigBytes,
		Remaining: paperAbs,
		CreatedAt: time.Now(),
	}, nil
}
