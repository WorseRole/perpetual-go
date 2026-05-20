package chain

import (
	"context"
	"fmt"
	"math/big"
	"time"

	"github.com/ethereum/go-ethereum/ethclient"
	"go.uber.org/zap"
)

// Client 封装 go-ethereum ethclient，提供带重试的连接管理。
type Client struct {
	ec     *ethclient.Client
	rpcURL string
	log    *zap.Logger
}

// NewClient 建立 WebSocket 或 HTTP RPC 连接。
func NewClient(ctx context.Context, rpcURL string, log *zap.Logger) (*Client, error) {
	ec, err := dialWithRetry(ctx, rpcURL, log)
	if err != nil {
		return nil, err
	}
	return &Client{ec: ec, rpcURL: rpcURL, log: log}, nil
}

// Eth 返回底层 ethclient.Client（供需要直接访问的场景使用）。
func (c *Client) Eth() *ethclient.Client { return c.ec }

// ChainID 查询当前网络的 chainID。
func (c *Client) ChainID(ctx context.Context) (*big.Int, error) {
	return c.ec.ChainID(ctx)
}

// SuggestGasPrice 返回当前推荐 gas price（wei）。
func (c *Client) SuggestGasPrice(ctx context.Context) (*big.Int, error) {
	return c.ec.SuggestGasPrice(ctx)
}

// Close 关闭连接。
func (c *Client) Close() { c.ec.Close() }

// dialWithRetry 带指数退避重试的连接方法（最多 5 次）。
func dialWithRetry(ctx context.Context, rpcURL string, log *zap.Logger) (*ethclient.Client, error) {
	var (
		ec  *ethclient.Client
		err error
	)
	backoff := 500 * time.Millisecond
	for i := 0; i < 5; i++ {
		ec, err = ethclient.DialContext(ctx, rpcURL)
		if err == nil {
			return ec, nil
		}
		log.Warn("ethclient dial failed, retrying",
			zap.Int("attempt", i+1),
			zap.Duration("backoff", backoff),
			zap.Error(err),
		)
		select {
		case <-ctx.Done():
			return nil, fmt.Errorf("chain: context cancelled during dial: %w", ctx.Err())
		case <-time.After(backoff):
		}
		backoff *= 2
	}
	return nil, fmt.Errorf("chain: failed to connect to %s after retries: %w", rpcURL, err)
}
