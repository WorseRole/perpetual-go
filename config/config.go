package config

import (
	"log"
	"strings"

	"github.com/spf13/viper"
)

// Config 整体配置
type Config struct {
	Ethereum  EthereumConfig
	Kafka     KafkaConfig
	Order     OrderServiceConfig
	Matching  MatchingConfig
	Execution ExecutionConfig
}

// EthereumConfig 链连接配置
type EthereumConfig struct {
	RPCURL         string `mapstructure:"rpc_url"`
	ChainID        int64  `mapstructure:"chain_id"`
	DealerAddress  string `mapstructure:"dealer_address"`
	PerpBTCAddress string `mapstructure:"perp_btc_address"`
	PerpETHAddress string `mapstructure:"perp_eth_address"`
	// 执行网关私钥（order sender 对应的 EOA）
	ExecutorPrivKey string `mapstructure:"executor_priv_key"`
}

// KafkaConfig Kafka 连接配置
type KafkaConfig struct {
	Brokers      []string `mapstructure:"brokers"`
	TopicOrders  string   `mapstructure:"topic_orders"`  // 新订单
	TopicCancel  string   `mapstructure:"topic_cancel"`  // 撤单
	TopicFills   string   `mapstructure:"topic_fills"`   // 待结算撮合结果
	TopicConfirm string   `mapstructure:"topic_confirm"` // 链上确认结果
}

// OrderServiceConfig 订单服务配置
type OrderServiceConfig struct {
	ListenAddr string `mapstructure:"listen_addr"`
}

// MatchingConfig 撮合引擎配置
type MatchingConfig struct {
	// 批量打包阈值：达到此数量就触发执行
	BatchSize int `mapstructure:"batch_size"`
	// 批量打包最大等待时间（毫秒）
	BatchIntervalMs int `mapstructure:"batch_interval_ms"`
}

// ExecutionConfig 执行网关配置
type ExecutionConfig struct {
	// gas price 上限（gwei）
	MaxGasPriceGwei int64 `mapstructure:"max_gas_price_gwei"`
	// 链上确认等待超时（秒）
	ConfirmTimeoutSec int `mapstructure:"confirm_timeout_sec"`
}

// Load 从文件或环境变量加载配置
func Load(cfgFile string) (*Config, error) {
	v := viper.New()

	if cfgFile != "" {
		v.SetConfigFile(cfgFile)
	} else {
		v.SetConfigName("config")
		v.SetConfigType("yaml")
		v.AddConfigPath(".")
		v.AddConfigPath("./config")
	}

	// 环境变量优先，前缀 META_
	v.SetEnvPrefix("META")
	v.SetEnvKeyReplacer(strings.NewReplacer(".", "_"))
	v.AutomaticEnv()

	// 合理的默认值
	v.SetDefault("ethereum.chain_id", 11155111) // Sepolia
	v.SetDefault("kafka.brokers", []string{"localhost:9092"})
	v.SetDefault("kafka.topic_orders", "perpetual.orders.new")
	v.SetDefault("kafka.topic_cancel", "perpetual.orders.cancel")
	v.SetDefault("kafka.topic_fills", "perpetual.fills.pending")
	v.SetDefault("kafka.topic_confirm", "perpetual.fills.confirmed")
	v.SetDefault("order.listen_addr", ":8080")
	v.SetDefault("matching.batch_size", 20)
	v.SetDefault("matching.batch_interval_ms", 200)
	v.SetDefault("execution.max_gas_price_gwei", 50)
	v.SetDefault("execution.confirm_timeout_sec", 60)

	if err := v.ReadInConfig(); err != nil {
		// 找不到文件时只使用默认值 + 环境变量，不报错
		if _, ok := err.(viper.ConfigFileNotFoundError); !ok {
			return nil, err
		}
		log.Println("[config] config file not found, using defaults + env")
	}

	var cfg Config
	if err := v.Unmarshal(&cfg); err != nil {
		return nil, err
	}
	return &cfg, nil
}
