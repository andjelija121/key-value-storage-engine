package wal

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"

	"napredni_projekat/internal/blockmanager"
	"napredni_projekat/internal/config"
)

func newTestWAL(t *testing.T, segmentBlocks, maxRecords int) *WAL {
	t.Helper()

	bm, err := blockmanager.NewBlockManager(4096, 10)
	if err != nil {
		t.Fatal(err)
	}

	cfg := config.DefaultWALConfig()
	cfg.Directory = filepath.Join(t.TempDir(), "wal")
	cfg.SegmentSizeBlocks = segmentBlocks
	cfg.MaxRecordsPerSegment = maxRecords
	cfg.SyncOnWrite = true

	w, err := NewWAL(cfg, bm)
	if err != nil {
		t.Fatal(err)
	}

	return w
}

func TestAppendSmallRecord(t *testing.T) {
	w := newTestWAL(t, 2, 10)

	record := &Record{
		Key:   []byte("ime"),
		Value: []byte("Ana"),
	}

	if err := w.Append(record); err != nil {
		t.Fatal(err)
	}

	path := w.segmentPath(0)

	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}

	if info.Size() != 4096 {
		t.Fatalf("expected file size 4096, got %d", info.Size())
	}

	block, err := w.bm.ReadBlock(path, 0)
	if err != nil {
		t.Fatal(err)
	}

	// Record je serijalizovan unutar fragmenta.
	serializedRecord, err := record.Serialize()
	if err != nil {
		t.Fatal(err)
	}

	fragmentSize := FragmentHeaderSize +
		len(serializedRecord) +
		CanarySize

	fragment, err := DeserializeFragment(block[:fragmentSize])
	if err != nil {
		t.Fatal(err)
	}

	if fragment.Type != FragmentFull {
		t.Fatalf("expected FULL fragment, got %d", fragment.Type)
	}

	if fragment.RecordID != 1 {
		t.Fatalf("expected RecordID 1, got %d", fragment.RecordID)
	}

	if !bytes.Equal(fragment.Data, serializedRecord) {
		t.Fatal("fragment payload differs from record")
	}
}

func TestAppendMultipleRecords(t *testing.T) {
	w := newTestWAL(t, 2, 10)

	first := &Record{
		Key:   []byte("ime"),
		Value: []byte("Ana"),
	}

	second := &Record{
		Key:   []byte("grad"),
		Value: []byte("Novi Sad"),
	}

	if err := w.Append(first); err != nil {
		t.Fatal(err)
	}

	if err := w.Append(second); err != nil {
		t.Fatal(err)
	}

	if w.currentSegmentIndex != 0 {
		t.Fatal("records should fit in first segment")
	}

	if w.currentBlockIndex != 0 {
		t.Fatal("records should fit in first block")
	}

	if w.currentRecordCount != 2 {
		t.Fatalf(
			"expected 2 records, got %d",
			w.currentRecordCount,
		)
	}

	if w.lastSequenceNo != 2 {
		t.Fatalf(
			"expected last sequence number 2, got %d",
			w.lastSequenceNo,
		)
	}
}

func TestAppendAcrossSegments(t *testing.T) {
	// Jedan blok po segmentu.
	w := newTestWAL(t, 1, 10)

	record := &Record{
		Key:   []byte("large"),
		Value: bytes.Repeat([]byte("A"), 9000),
	}

	if err := w.Append(record); err != nil {
		t.Fatal(err)
	}

	// 9000 bajtova ne moze stati u jedan blok.
	if w.currentSegmentIndex < 1 {
		t.Fatal("expected record to cross segment boundary")
	}

	// Zapis je zapocet u segmentu 0.
	if w.recordCounts[0] != 1 {
		t.Fatalf(
			"expected 1 started record in segment 0, got %d",
			w.recordCounts[0],
		)
	}

	// Segment 1 sadrzi nastavak, ne novi zapis.
	if w.recordCounts[1] != 0 {
		t.Fatalf(
			"expected 0 started records in segment 1, got %d",
			w.recordCounts[1],
		)
	}

	// Provjeravamo da segmentni fajlovi postoje.
	for i := 0; i <= w.currentSegmentIndex; i++ {
		if _, err := os.Stat(w.segmentPath(i)); err != nil {
			t.Fatalf("segment %d does not exist: %v", i, err)
		}
	}
}
