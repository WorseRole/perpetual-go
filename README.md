# perpetual-go

MetaNode 永续合约 Go 后端，对接 [perpetual-contract](../perpetual-contract)（Solidity/Foundry）。

## 架构概览

```
用户 HTTP
    │  POST /v1/order
    ▼
┌─────────────┐
│ order 服务  │  验签 + 发布 Kafka
└──────┬──────┘
       │ perpetual.orders.new
       ▼
┌─────────────────┐   perpetual.orders.cancel
│ matching 引擎   │◄────────────────────────────
│  红黑树订单簿  │
│  + WAL         │──► perpetual.fills.pending
└──────┬──────────┘
       │
       ▼
┌─────────────────┐
│ execution 网关  │   Perpetual.trade(tradeData)
│  批量 → 上链   │──────────────────────────────► EVM
└──────┬──────────┘
       │
       ▼ perpetual.fills.confirmed
```

## 目录结构

```
perpetual-go/
├── config/          # 配置加载（viper）
├── pkg/
│   ├── types/       # Order、Fill、Kafka 消息体
│   ├── eip712/      # EIP-712 签名 & 验证（与合约完全对应）
│   └── chain/       # ABI 编解码、ethclient 封装、合约调用
├── internal/
│   ├── orderbook/   # 红黑树订单簿（bids 降序 / asks 升序）+ FIFO 队列
│   └── wal/         # 追加写日志（WAL），用于崩溃恢复
└── services/
    ├── order/       # HTTP 接单服务（gin）
    ├── matching/    # 撮合引擎（Kafka 消费者 + 订单簿）
    └── execution/   # 执行网关（批量上链）
```

## 快速开始

### 1. 依赖

- Go 1.21+
- Kafka（本地或 Docker）
- 部署好的 MetaNode 合约（参考 perpetual-contract/script/DeploySepolia.s.sol）

### 2. 配置

```bash
cp config.example.yaml config.yaml
# 编辑 config.yaml，填写 RPC URL、合约地址、executor 私钥
```

### 3. 安装依赖

```bash
make tidy
```

### 4. 运行服务

三个服务可独立启动：

```bash
# 终端 1：订单接入
make order

# 终端 2：撮合引擎
make matching

# 终端 3：执行网关
make execution
```

## 关键设计说明

### EIP-712 签名

完全对应合约 `src/libraries/EIP712.sol` 和 `src/libraries/Trading.sol`：

- `ORDER_TYPEHASH = keccak256("Order(address perp,address signer,int128 paperAmount,int128 creditAmount,bytes32 info)")`
- struct hash 中 `int128` 通过补码符号扩展至 32 字节
- Domain：name="MetaNode"，version="1"，chainId，verifyingContract=dealer

### info 字段布局（bytes32，大端序）

| 偏移       | 字段            | 类型   |
|----------|---------------|------|
| [0:8)    | makerFeeRate  | int64（1e18 基数） |
| [8:16)   | takerFeeRate  | int64  |
| [16:24)  | expiration    | uint64（unix 秒） |
| [24:32)  | nonce         | uint64 |

### tradeData 编码

```go
// 等价于合约中的 abi.decode(tradeData, (Types.Order[], bytes[], uint256[]))
// orderList[0] = Taker，orderList[1..n] = Makers（按 signer 地址升序）
abi.encode([]Order, [][]byte, []*big.Int)
```

### 订单簿

- 买方（bids）：红黑树按价格**降序**，队头 = best bid
- 卖方（asks）：红黑树按价格**升序**，队头 = best ask
- 相同价格内按时间优先（FIFO 队列）

### WAL 恢复流程

1. 服务启动 → `Engine.Recover()` 读取 WAL 重建内存订单簿
2. 每条挂单/撤单/成交在修改内存前先写 WAL
3. 链上确认后可 checkpoint（未来功能）

## 安全注意事项

- `executor_priv_key` 生产环境请接入 AWS KMS / HashiCorp Vault
- 私钥对应地址必须已在合约中注册为 `orderSender`（通过 `MetaNodeOperation.setOrderSender`）
- HTTP 服务建议在内网部署，通过 API Gateway / nginx 做速率限制
