package config

import (
	"encoding/json"
	"fmt"
	"os"
)

type WALConfig struct {
	Directory string `json:"directory"`

	// Broj blokova u jednom WAL segmentu
	SegmentSizeBlocks int `json:"segment_size_blocks"`

	// Maksimalan broj zapisa u segmentu
	MaxRecordsPerSegment int `json:"max_records_per_segment"`

	SyncOnWrite bool `json:"sync_on_write"`
}

func DefaultWALConfig() WALConfig {
	return WALConfig{
		Directory:            "data/wal",
		SegmentSizeBlocks:    16,
		MaxRecordsPerSegment: 100,
		SyncOnWrite:          true,
	}
}

type Config struct {
	WAL          WALConfig          `json:"wal"`
	BlockManager BlockManagerConfig `json:"block_manager"`
}

func DefaultConfig() Config {
	return Config{
		WAL:          DefaultWALConfig(),
		BlockManager: DefaultBlockManagerConfig(),
	}
}

type BlockManagerConfig struct {
	BlockSize     int `json:"block_size"`
	CacheCapacity int `json:"cache_capacity"`
}

func DefaultBlockManagerConfig() BlockManagerConfig {
	return BlockManagerConfig{
		BlockSize:     4096,
		CacheCapacity: 100,
	}
}

func LoadConfig(path string) (Config, error) {
	cfg := DefaultConfig()

	data, err := os.ReadFile(path)
	if err != nil {
		return Config{}, err
	}

	if err := json.Unmarshal(data, &cfg); err != nil {
		return Config{}, err
	}

	if cfg.WAL.Directory == "" {
		return Config{}, fmt.Errorf(
			"WAL directory cannot be empty",
		)
	}

	if cfg.WAL.SegmentSizeBlocks <= 0 {
		return Config{}, fmt.Errorf(
			"segment_size_blocks must be positive",
		)
	}

	if cfg.WAL.MaxRecordsPerSegment <= 0 {
		return Config{}, fmt.Errorf(
			"max_records_per_segment must be positive",
		)
	}

	if cfg.BlockManager.BlockSize != 4096 &&
		cfg.BlockManager.BlockSize != 8192 &&
		cfg.BlockManager.BlockSize != 16384 {
		return Config{}, fmt.Errorf(
			"block_size must be 4096, 8192 or 16384",
		)
	}

	if cfg.BlockManager.CacheCapacity <= 0 {
		return Config{}, fmt.Errorf(
			"cache_capacity must be positive",
		)
	}

	return cfg, nil
}
