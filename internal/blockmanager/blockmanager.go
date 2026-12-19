package blockmanager

import (
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
)

type BlockManager struct {
	blockSize int
	cache     *LRUCache
	mu        sync.Mutex
}

func (bm *BlockManager) BlockSize() int {
	return bm.blockSize
}

func NewBlockManager(blockSize, cacheCapacity int) (*BlockManager, error) {
	if blockSize != 4096 && blockSize != 8192 && blockSize != 16384 {
		return nil, fmt.Errorf("unsupported block size: %d", blockSize)
	}

	if cacheCapacity <= 0 {
		return nil, fmt.Errorf("cache capacity must be positive")
	}

	return &BlockManager{
		blockSize: blockSize,
		cache:     NewLRUCache(cacheCapacity),
	}, nil
}

// ReadBlock prvo provjerava kes, a zatim disk.
func (bm *BlockManager) ReadBlock(path string, blockIndex int) ([]byte, error) {
	if blockIndex < 0 {
		return nil, fmt.Errorf("invalid block index: %d", blockIndex)
	}

	bm.mu.Lock()
	defer bm.mu.Unlock()

	key := BlockKey{
		Path:  filepath.Clean(path),
		Index: blockIndex,
	}

	if data, exists := bm.cache.Get(key); exists {
		return data, nil
	}

	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer file.Close()

	data := make([]byte, bm.blockSize)
	offset := int64(blockIndex) * int64(bm.blockSize)

	n, err := file.ReadAt(data, offset)
	if err != nil {
		return nil, fmt.Errorf("reading block: %w", err)
	}

	if n != bm.blockSize {
		return nil, io.ErrUnexpectedEOF
	}

	bm.cache.Put(key, data)

	return data, nil
}

// WriteBlock zapisuje blok na disk i azurira kes.
func (bm *BlockManager) WriteBlock(path string, blockIndex int, data []byte) error {
	if blockIndex < 0 {
		return fmt.Errorf("invalid block index: %d", blockIndex)
	}

	if len(data) != bm.blockSize {
		return fmt.Errorf(
			"invalid block length: got %d, expected %d",
			len(data),
			bm.blockSize,
		)
	}

	bm.mu.Lock()
	defer bm.mu.Unlock()

	file, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0644)
	if err != nil {
		return err
	}
	defer file.Close()

	offset := int64(blockIndex) * int64(bm.blockSize)

	n, err := file.WriteAt(data, offset)
	if err != nil {
		return fmt.Errorf("writing block: %w", err)
	}

	if n != bm.blockSize {
		return io.ErrShortWrite
	}

	key := BlockKey{
		Path:  filepath.Clean(path),
		Index: blockIndex,
	}

	bm.cache.Put(key, data)

	return nil
}

// NewEmptyBlock kreira blok popunjen nulama.
func (bm *BlockManager) NewEmptyBlock() []byte {
	return make([]byte, bm.blockSize)
}

// CreateFile kreira direktorijum i novi fajl.

// Kada WAL prvi put počne da radi, možda direktorijum data/wal uopšte ne postoji.
// Zato nam treba funkcija koja će kreirati direktorijum i faj
func (bm *BlockManager) CreateFile(path string) error {
	bm.mu.Lock()
	defer bm.mu.Unlock()

	dir := filepath.Dir(path)

	if err := os.MkdirAll(dir, 0755); err != nil {
		return fmt.Errorf("creating directory: %w", err)
	}

	file, err := os.OpenFile(
		path,
		os.O_CREATE|os.O_EXCL|os.O_RDWR,
		0644,
	)
	if err != nil {
		return fmt.Errorf("creating file: %w", err)
	}

	return file.Close()
}

// Sync sinhronizuje izmjene fajla sa diskom.
func (bm *BlockManager) Sync(path string) error {
	bm.mu.Lock()
	defer bm.mu.Unlock()

	file, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		return err
	}
	defer file.Close()

	return syncFile(file)
}
//uklanjanje nepotpunih blokova 
func (bm *BlockManager) TruncateFile(
    path string,
    size int64,
) error {
    bm.mu.Lock()
    defer bm.mu.Unlock()

    if size < 0 {
        return fmt.Errorf("negative truncate size")
    }

    if size%int64(bm.blockSize) != 0 {
        return fmt.Errorf(
            "truncate size must be block aligned",
        )
    }

    file, err := os.OpenFile(path, os.O_RDWR, 0)
    if err != nil {
        return err
    }
    defer file.Close()

    info, err := file.Stat()
    if err != nil {
        return err
    }

    if size > info.Size() {
        return fmt.Errorf(
            "truncate cannot extend the file",
        )
    }

    if err := file.Truncate(size); err != nil {
        return err
    }

    // Uklanjamo blokove koji su obrisani sa diska.
    firstRemoved := int(size / int64(bm.blockSize))
    oldBlockCount := int(
        (info.Size() + int64(bm.blockSize) - 1) /
            int64(bm.blockSize),
    )

    for i := firstRemoved; i < oldBlockCount; i++ {
        bm.cache.Remove(BlockKey{
            Path:  path,
            Index: i,
        })
    }

    return file.Sync()
}

func (bm *BlockManager) DeleteFile(path string) error {
    bm.mu.Lock()
    defer bm.mu.Unlock()

    info, err := os.Stat(path)
    if err != nil {
        return err
    }

    if err := os.Remove(path); err != nil {
        return err
    }

    blockCount := int(
        (info.Size() + int64(bm.blockSize) - 1) /
            int64(bm.blockSize),
    )

    for i := 0; i < blockCount; i++ {
        bm.cache.Remove(BlockKey{
            Path:  path,
            Index: i,
        })
    }

    return nil
}

