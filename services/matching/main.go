package main

import (
	"context"
	"os"
	"os/signal"
	"syscall"

	"github.com/segmentio/kafka-go"
	"go.uber.org/zap"

	"github.com/metanode/perpetual-go/config"
)

func main() {
	log, _ := zap.NewProduction()
	defer log.Sync()

	// 1. 加载配置（Kafka brokers、topic 名等）
	cfg, err := config.Load("")
	if err != nil {
		log.Fatal("load config", zap.Error(err))
	}

	// 2. 创建 Kafka 订单消费者（持续监听 perpetual.orders.new topic）
	//    GroupID 用于消费者组标识（同一 group 的多个消费者会分摊分区）
	orderReader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:  cfg.Kafka.Brokers,
		Topic:    cfg.Kafka.TopicOrders,    // 订单 topic
		GroupID:  "matching-engine-orders", // 消费者组 ID
		MinBytes: 1,                        // 最少读 1 byte（不等待）
		MaxBytes: 1 << 20,                  // 单次最多读 1 MB
	})

	// 3. 创建 Kafka 撤单消费者（持续监听 perpetual.orders.cancel topic）
	cancelReader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:  cfg.Kafka.Brokers,
		Topic:    cfg.Kafka.TopicCancel,    // 撤单 topic
		GroupID:  "matching-engine-cancel", // 消费者组 ID
		MinBytes: 1,
		MaxBytes: 1 << 20,
	})

	// 4. 创建 Kafka 成交结果生产者（发布到 perpetual.fills.pending topic）
	fillWriter := &kafka.Writer{
		Addr:         kafka.TCP(cfg.Kafka.Brokers...),
		Topic:        cfg.Kafka.TopicFills, // 成交结果 topic
		Balancer:     &kafka.LeastBytes{},  // 选择分区的策略
		RequiredAcks: kafka.RequireOne,     // 需要 1 个副本确认
	}

	// 5. 确定 WAL 文件路径（用于崩溃恢复）
	walPath := "matching.wal"
	if p := os.Getenv("META_WAL_PATH"); p != "" {
		walPath = p
	}

	// 6. 创建撮合引擎，注入三个 Kafka reader/writer 和 WAL
	engine, err := NewEngine(walPath, orderReader, cancelReader, fillWriter, log)
	if err != nil {
		log.Fatal("create matching engine", zap.Error(err))
	}
	defer engine.Close()

	// 7. 从 WAL 恢复内存状态（防止重启丢数据）
	if err := engine.Recover(); err != nil {
		log.Fatal("WAL recovery failed", zap.Error(err))
	}

	// 8. 创建可取消的 context（用于优雅关闭）
	ctx, cancel := context.WithCancel(context.Background())

	// 9. 监听系统信号（Ctrl+C 或 SIGTERM），触发时取消 context
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		<-quit
		log.Info("shutting down matching engine")
		cancel() // 取消 context，engine.Run() 会停止
	}()

	// ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
	// 10. 启动撮合引擎（阻塞式，内部持续消费 Kafka 消息）
	//     ↓
	//     engine.Run(ctx) 内部的逻辑：
	//     - 启动两个 goroutine 分别读 orderReader 和 cancelReader
	//     - 主循环不断从这两个 reader 接收消息
	//     - 调用 handleOrder() / handleCancel() 处理
	//     - 有成交结果就写入 fillWriter（发回 Kafka）
	//     - 当 ctx 取消时，engine 停止并返回
	// ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

	log.Info("matching engine started")
	if err := engine.Run(ctx); err != nil && err != context.Canceled {
		log.Error("matching engine exited with error", zap.Error(err))
	}
}
