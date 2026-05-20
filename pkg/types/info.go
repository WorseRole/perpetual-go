package types

import (
	"encoding/binary"
	"math"
	"time"
)

// info 字段 bit 布局（256 bits = 32 bytes，大端序）：
//
//	[  0: 8) = makerFeeRate  (int64,  1e18 基数小数，负数表示返佣)
//	[  8:16) = takerFeeRate  (int64,  1e18 基数小数)
//	[ 16:24) = expiration    (uint64, unix 秒级时间戳)
//	[ 24:32) = nonce         (uint64, 防重放随机数)
//
// 对应合约：src/libraries/Trading.sol → _info2MakerFeeRate / _info2TakerFeeRate / _info2Expiration

// EncodeInfo 将四个字段打包为 32 字节的 info 字段。
func EncodeInfo(makerFeeRate, takerFeeRate int64, expiration time.Time, nonce uint64) [32]byte {
	var info [32]byte
	binary.BigEndian.PutUint64(info[0:8], uint64(makerFeeRate))
	binary.BigEndian.PutUint64(info[8:16], uint64(takerFeeRate))
	binary.BigEndian.PutUint64(info[16:24], uint64(expiration.Unix()))
	binary.BigEndian.PutUint64(info[24:32], nonce)
	return info
}

// DecodeInfo 从 32 字节 info 字段中解析各字段。
func DecodeInfo(info [32]byte) (makerFeeRate, takerFeeRate int64, expiration time.Time, nonce uint64) {
	makerFeeRate = int64(binary.BigEndian.Uint64(info[0:8]))
	takerFeeRate = int64(binary.BigEndian.Uint64(info[8:16]))
	exp := binary.BigEndian.Uint64(info[16:24])
	expiration = time.Unix(int64(exp), 0)
	nonce = binary.BigEndian.Uint64(info[24:32])
	return
}

// IsExpired 判断订单是否已过期。
func IsExpired(info [32]byte) bool {
	_, _, expiration, _ := DecodeInfo(info)
	return time.Now().After(expiration)
}

// FeeRateFromBps 将 basis points（1 bps = 0.01%）转换为 1e18 基数小数。
// 例如：5 bps = 5e13 (= 0.0005 * 1e18)
func FeeRateFromBps(bps int64) int64 {
	// 1 bps = 1e14（1e18 / 10000）
	const one = int64(1e18)
	if bps > math.MaxInt64/one*10000 {
		panic("fee rate overflow")
	}
	return bps * (one / 10000)
}
