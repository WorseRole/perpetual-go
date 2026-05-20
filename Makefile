# ============================================================
# perpetual-go — MetaNode Go 后端
# ============================================================

.PHONY: all build tidy lint test order matching execution

## 默认目标：编译所有服务
all: build

## 安装依赖
tidy:
	go mod tidy

## 编译所有服务
build:
	go build ./services/order/...
	go build ./services/matching/...
	go build ./services/execution/...

## 运行测试
test:
	go test ./... -v

## 运行 lint
lint:
	golangci-lint run ./...

## 单独运行订单服务
order:
	go run ./services/order/main.go

## 单独运行撮合引擎
matching:
	go run ./services/matching/main.go

## 单独运行执行网关
execution:
	go run ./services/execution/main.go

## 生成合约 Go 绑定（需要 abigen + foundry 编译产物）
## 先在 perpetual-contract 目录执行 make build，然后执行此命令
abigen:
	abigen --abi=../perpetual-contract/out/Perpetual.sol/Perpetual.json \
	       --pkg=contract \
	       --out=pkg/chain/perpetual_gen.go
	abigen --abi=../perpetual-contract/out/MetaNodeDealer.sol/MetaNodeDealer.json \
	       --pkg=contract \
	       --out=pkg/chain/dealer_gen.go
