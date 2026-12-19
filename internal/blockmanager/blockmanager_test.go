package blockmanager
import (
	"bytes"
	"os"
	"path/filepath"
	"testing"
)
func TestTruncateFile(t *testing.T) {
    dir := t.TempDir()
    path := filepath.Join(dir, "test.wal")

    bm, err := NewBlockManager(4096, 10)
    if err != nil {
        t.Fatal(err)
    }

    if err := bm.CreateFile(path); err != nil {
        t.Fatal(err)
    }

    // Upisujemo tri bloka.
    for i := 0; i < 3; i++ {
        block := bytes.Repeat(
            []byte{byte(i + 1)}, 4096,
        )

        if err := bm.WriteBlock(path, i, block); err != nil {
            t.Fatal(err)
        }
    }

    // Uklanjamo treci blok.
    if err := bm.TruncateFile(path, 8192); err != nil {
        t.Fatal(err)
    }

    info, err := os.Stat(path)
    if err != nil {
        t.Fatal(err)
    }

    if info.Size() != 8192 {
        t.Fatalf(
            "expected size 8192, got %d",
            info.Size(),
        )
    }

    // Blok 2 vise ne smije biti dostupan,
    // cak ni iz LRU kesa.
    if _, err := bm.ReadBlock(path, 2); err == nil {
        t.Fatal("expected error reading removed block")
    }

    // Blokovi 0 i 1 moraju ostati citljivi.
    for i := 0; i < 2; i++ {
        block, err := bm.ReadBlock(path, i)
        if err != nil {
            t.Fatal(err)
        }

        if block[0] != byte(i+1) {
            t.Fatalf("block %d corrupted", i)
        }
    }
}
