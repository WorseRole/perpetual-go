// Package eip712 实现 MetaNode 合约的 EIP-712 签名与验证。
//
// 完全对应合约：
//
//	src/libraries/EIP712.sol   — domainSeparator 计算
//	src/libraries/Trading.sol  — _structHash, ORDER_TYPEHASH
//	src/MetaNodeStorage.sol    — DOMAIN_NAME="MetaNode", DOMAIN_VERSION="1"
package eip712

import (
	"crypto/ecdsa"
	"errors"
	"fmt"
	"math/big"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/crypto"
	"github.com/metanode/perpetual-go/pkg/types"
)

// ORDER_TYPEHASH 对应合约中的：
//
//	keccak256("Order(address perp,address signer,int128 paperAmount,int128 creditAmount,bytes32 info)")
//
// 注意：int128 是精确类型名，不是 int256。
var ORDER_TYPEHASH = crypto.Keccak256Hash([]byte(
	"Order(address perp,address signer,int128 paperAmount,int128 creditAmount,bytes32 info)",
))

// EIP712_DOMAIN_TYPEHASH 对应标准 EIP-712 域分隔符哈希
var EIP712_DOMAIN_TYPEHASH = crypto.Keccak256Hash([]byte(
	"EIP712Domain(string name,string version,uint256 chainId,address verifyingContract)",
))

// Signer 持有 domain separator，提供签名与验证功能。
type Signer struct {
	domainSeparator   [32]byte
	chainID           *big.Int
	verifyingContract common.Address
}

// New 创建 Signer，需提供 chainID 与 dealer 合约地址。
// 对应合约 EIP712._buildDomainSeparator：
//
//	keccak256(abi.encode(
//	    DOMAIN_TYPEHASH,
//	    keccak256("MetaNode"),
//	    keccak256("1"),
//	    block.chainid,
//	    address(this)  // dealer 地址
//	))
func New(chainID *big.Int, dealerAddr common.Address) *Signer {
	sep := buildDomainSeparator(chainID, dealerAddr)
	return &Signer{
		domainSeparator:   sep,
		chainID:           new(big.Int).Set(chainID),
		verifyingContract: dealerAddr,
	}
}

// DomainSeparator 返回当前域分隔符（用于调试）。
func (s *Signer) DomainSeparator() [32]byte { return s.domainSeparator }

// Hash 计算订单的 EIP-712 最终哈希（待签名数据）。
// 等价于合约的 _hashTypedDataV4(structHash)。
func (s *Signer) Hash(order *types.Order) [32]byte {
	structHash := structHash(order)
	// keccak256("\x19\x01" || domainSeparator || structHash)
	buf := make([]byte, 2+32+32)
	buf[0] = 0x19
	buf[1] = 0x01
	copy(buf[2:34], s.domainSeparator[:])
	copy(buf[34:66], structHash[:])
	return crypto.Keccak256Hash(buf)
}

// Sign 使用私钥对订单签名，返回 65 字节的 [R || S || V]（V=27 或 28）。
func (s *Signer) Sign(order *types.Order, privKey *ecdsa.PrivateKey) ([]byte, error) {
	hash := s.Hash(order)
	sig, err := crypto.Sign(hash[:], privKey)
	if err != nil {
		return nil, fmt.Errorf("eip712: sign failed: %w", err)
	}
	// go-ethereum 返回 [R||S||V]，V=0 或 1
	// 以太坊约定 V=27 或 28
	sig[64] += 27
	return sig, nil
}

// Verify 验证签名并返回恢复出的签名者地址。
// 若签名者与 order.Signer 不匹配，返回 ErrSignerMismatch。
func (s *Signer) Verify(order *types.Order, sig []byte) (common.Address, error) {
	if len(sig) != 65 {
		return common.Address{}, errors.New("eip712: signature must be 65 bytes")
	}
	hash := s.Hash(order)
	// 将 V 从 27/28 还原为 0/1
	sigCopy := make([]byte, 65)
	copy(sigCopy, sig)
	if sigCopy[64] >= 27 {
		sigCopy[64] -= 27
	}
	pubKeyBytes, err := crypto.Ecrecover(hash[:], sigCopy)
	if err != nil {
		return common.Address{}, fmt.Errorf("eip712: ecrecover failed: %w", err)
	}
	pubKey, err := crypto.UnmarshalPubkey(pubKeyBytes)
	if err != nil {
		return common.Address{}, fmt.Errorf("eip712: unmarshal pubkey: %w", err)
	}
	recovered := crypto.PubkeyToAddress(*pubKey)
	if recovered != order.Signer {
		return recovered, fmt.Errorf("eip712: %w: expected %s got %s",
			ErrSignerMismatch, order.Signer.Hex(), recovered.Hex())
	}
	return recovered, nil
}

// ErrSignerMismatch 恢复地址与 order.Signer 不一致
var ErrSignerMismatch = errors.New("signer mismatch")

// ─────────────────────────────────────────
// 内部函数
// ─────────────────────────────────────────

// buildDomainSeparator 计算 EIP-712 domain separator
func buildDomainSeparator(chainID *big.Int, dealerAddr common.Address) [32]byte {
	// abi.encode(DOMAIN_TYPEHASH, keccak256("MetaNode"), keccak256("1"), chainId, dealerAddr)
	nameHash := crypto.Keccak256Hash([]byte("MetaNode"))
	versionHash := crypto.Keccak256Hash([]byte("1"))

	buf := make([]byte, 5*32)
	copy(buf[0:32], EIP712_DOMAIN_TYPEHASH[:])
	copy(buf[32:64], nameHash[:])
	copy(buf[64:96], versionHash[:])
	// chainId 是 uint256，左对齐为 32 bytes（大端）
	chainIDBytes := chainID.FillBytes(make([]byte, 32))
	copy(buf[96:128], chainIDBytes)
	// address 右对齐于 32 bytes
	copy(buf[140:160], dealerAddr[:]) // 20 bytes，偏移 140 = 128 + 12
	return crypto.Keccak256Hash(buf)
}

// structHash 计算订单的 struct hash。
//
// 对应 Trading._structHash：
//
//	keccak256(abi.encode(
//	    ORDER_TYPEHASH,   // [  0: 32)
//	    perp,             // [ 32: 64)  address padded to 32 bytes
//	    signer,           // [ 64: 96)  address padded to 32 bytes
//	    paperAmount,      // [ 96:128)  int128 sign-extended to 32 bytes (int256)
//	    creditAmount,     // [128:160)  int128 sign-extended to 32 bytes (int256)
//	    info,             // [160:192)  bytes32
//	))
func structHash(order *types.Order) [32]byte {
	buf := make([]byte, 6*32) // 192 bytes

	// ORDER_TYPEHASH
	copy(buf[0:32], ORDER_TYPEHASH[:])

	// perp（address）：右对齐于 32 bytes
	copy(buf[32+12:64], order.Perp[:])

	// signer（address）：右对齐于 32 bytes
	copy(buf[64+12:96], order.Signer[:])

	// paperAmount（int128 → int256 符号扩展为 32 bytes）
	int128ToBytes32(order.PaperAmount, buf[96:128])

	// creditAmount（int128 → int256 符号扩展为 32 bytes）
	int128ToBytes32(order.CreditAmount, buf[128:160])

	// info（bytes32）
	copy(buf[160:192], order.Info[:])

	return crypto.Keccak256Hash(buf)
}

// int128ToBytes32 将 int128 范围的 big.Int 符号扩展写入 dst（32 bytes，大端）。
// 负数用补码表示，等价于 Solidity 的 abi.encode(int256(int128(x)))。
func int128ToBytes32(v *big.Int, dst []byte) {
	if v.Sign() >= 0 {
		// 正数：直接填充，左边补 0
		b := v.Bytes()
		offset := 32 - len(b)
		copy(dst[offset:], b)
	} else {
		// 负数：补码。先计算 2^256 + v。
		two256 := new(big.Int).Lsh(big.NewInt(1), 256)
		pos := new(big.Int).Add(two256, v)
		b := pos.Bytes()
		offset := 32 - len(b)
		copy(dst[offset:], b)
		// 高位用 0xFF 补全（符号扩展）
		for i := 0; i < offset; i++ {
			dst[i] = 0xFF
		}
	}
}
