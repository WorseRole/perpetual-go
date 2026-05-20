package main

import (
	"context"
	"math/big"
	"os"
	"os/signal"
	"syscall"

	"github.com/segmentio/kafka-go"
	"go.uber.org/zap"

	"github.com/ethereum/go-ethereum/common"
	"github.com/metanode/perpetual-go/config"
	"github.com/metanode/perpetual-go/pkg/chain"
)

func main() {
	log, _ := zap.NewProduction()
	defer log.Sync()

	cfg, err := config.Load("")
	if err != nil {
		log.Fatal("load config", zap.Error(err))
	}

	// 建立链连接
	ctx := context.Background()
	client, err := chain.NewClient(ctx, cfg.Ethereum.RPCURL, log)
	if err != nil {
		log.Fatal("connect to chain", zap.Error(err))
	}
	defer client.Close()

	chainID := big.NewInt(cfg.Ethereum.ChainID)
	perpAddr := common.HexToAddress(cfg.Ethereum.PerpBTCAddress) // 可按需改为多 perp
	dealerAddr := common.HexToAddress(cfg.Ethereum.DealerAddress)

	perpClient := chain.NewPerpClient(client, perpAddr, dealerAddr, chainID, log)

	fillReader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:  cfg.Kafka.Brokers,
		Topic:    cfg.Kafka.TopicFills,
		GroupID:  "execution-gateway",
		MinBytes: 1,
		MaxBytes: 1 << 20,
	})
	confirmWriter := &kafka.Writer{
		Addr:         kafka.TCP(cfg.Kafka.Brokers...),
		Topic:        cfg.Kafka.TopicConfirm,
		Balancer:     &kafka.LeastBytes{},
		RequiredAcks: kafka.RequireOne,
	}

	gw := NewGateway(perpClient, fillReader, confirmWriter, cfg, log)
	defer gw.Close()

	runCtx, cancel := context.WithCancel(ctx)

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		<-quit
		log.Info("shutting down execution gateway")
		cancel()
	}()

	log.Info("execution gateway started")
	if err := gw.Run(runCtx); err != nil && err != context.Canceled {
		log.Error("execution gateway exited with error", zap.Error(err))
	}
}
