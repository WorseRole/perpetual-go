// Package wal 提供追加写的 Write-Ahead Log（WAL）。
//
// 使用流程：
//  1. 撮合引擎在修改内存订单簿状态前，先调用 Append 写入 WAL 记录。
//  2. 服务重启后调用 Recover 重放 WAL，恢复未提交的状态。
//  3. 执行网关确认链上成交后，调用 Checkpoint 截断已确认的记录。
//
// 文件格式（每条记录）：
//
//	[4 bytes length (big-endian uint32)] [N bytes JSON payload] [4 bytes CRC32 checksum]
package wal

import (
	"encoding/binary"
	"encoding/json"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"sync"
)

// RecordType WAL 记录类型
type RecordType string

const (
	RecordTypeOrder  RecordType = "ORDER"  // 新挂单
	RecordTypeCancel RecordType = "CANCEL" // 撤单
	RecordTypeFill   RecordType = "FILL"   // 撮合结果待提交
)

// Record 一条 WAL 日志记录
type Record struct {
	Type    RecordType      `json:"type"`
	Seq     uint64          `json:"seq"`     // 单调递增序列号
	Payload json.RawMessage `json:"payload"` // 业务数据（JSON）
}

// WAL 追加写日志
type WAL struct {
	mu   sync.Mutex
	f    *os.File
	path string
	seq  uint64
}

// Open 打开（或创建）WAL 文件，返回最大序列号以便调用方知道恢复进度。
func Open(path string) (*WAL, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o600)
	if err != nil {
		return nil, fmt.Errorf("wal: open %s: %w", path, err)
	}
	return &WAL{f: f, path: path}, nil
}

// Append 原子地向 WAL 追加一条记录。
// payload 会被 JSON 序列化后写入。
func (w *WAL) Append(recType RecordType, payload interface{}) (uint64, error) {
	w.mu.Lock()
	defer w.mu.Unlock()

	w.seq++
	payloadBytes, err := json.Marshal(payload)
	if err != nil {
		return 0, fmt.Errorf("wal: marshal payload: %w", err)
	}

	rec := Record{
		Type:    recType,
		Seq:     w.seq,
		Payload: payloadBytes,
	}
	recBytes, err := json.Marshal(rec)
	if err != nil {
		return 0, fmt.Errorf("wal: marshal record: %w", err)
	}

	if err := w.writeFrame(recBytes); err != nil {
		return 0, err
	}
	return w.seq, nil
}

// Recover 从文件头开始回放所有有效记录，通过 fn 回调传给调用方。
// 遇到损坏的记录（CRC 校验失败）则停止，返回已成功读取的记录数。
func (w *WAL) Recover(fn func(rec Record) error) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()

	if _, err := w.f.Seek(0, io.SeekStart); err != nil {
		return 0, fmt.Errorf("wal: seek: %w", err)
	}

	count := 0
	for {
		data, err := w.readFrame()
		if err == io.EOF {
			break
		}
		if err != nil {
			// 文件末尾可能有不完整写入，停止回放
			break
		}

		var rec Record
		if err := json.Unmarshal(data, &rec); err != nil {
			break
		}
		if rec.Seq > w.seq {
			w.seq = rec.Seq
		}
		if err := fn(rec); err != nil {
			return count, err
		}
		count++
	}

	// 恢复后定位到文件末尾，以便继续追加
	if _, err := w.f.Seek(0, io.SeekEnd); err != nil {
		return count, fmt.Errorf("wal: seek end: %w", err)
	}
	return count, nil
}

// Sync 将缓冲区刷到磁盘。
func (w *WAL) Sync() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.f.Sync()
}

// Close 关闭 WAL 文件。
func (w *WAL) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.f.Close()
}

// ─────────────────────────────────────────
// 内部：帧格式读写
// ─────────────────────────────────────────

// writeFrame 写入一帧：[4字节长度][内容][4字节CRC32]
func (w *WAL) writeFrame(data []byte) error {
	checksum := crc32.ChecksumIEEE(data)

	hdr := make([]byte, 4)
	binary.BigEndian.PutUint32(hdr, uint32(len(data)))

	ftr := make([]byte, 4)
	binary.BigEndian.PutUint32(ftr, checksum)

	buf := make([]byte, 0, 4+len(data)+4)
	buf = append(buf, hdr...)
	buf = append(buf, data...)
	buf = append(buf, ftr...)

	_, err := w.f.Write(buf)
	if err != nil {
		return fmt.Errorf("wal: write frame: %w", err)
	}
	return nil
}

// readFrame 读取一帧，校验 CRC32，返回内容。
func (w *WAL) readFrame() ([]byte, error) {
	hdr := make([]byte, 4)
	if _, err := io.ReadFull(w.f, hdr); err != nil {
		if err == io.EOF || err == io.ErrUnexpectedEOF {
			return nil, io.EOF
		}
		return nil, fmt.Errorf("wal: read header: %w", err)
	}
	length := binary.BigEndian.Uint32(hdr)

	data := make([]byte, length)
	if _, err := io.ReadFull(w.f, data); err != nil {
		return nil, io.EOF
	}

	ftr := make([]byte, 4)
	if _, err := io.ReadFull(w.f, ftr); err != nil {
		return nil, io.EOF
	}

	expected := crc32.ChecksumIEEE(data)
	got := binary.BigEndian.Uint32(ftr)
	if expected != got {
		return nil, fmt.Errorf("wal: CRC mismatch: expected %d got %d", expected, got)
	}
	return data, nil
}
