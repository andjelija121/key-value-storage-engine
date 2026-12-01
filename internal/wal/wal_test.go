package wal

import (
	"testing"

	"napredni_projekat/internal/config"
)

func TestWALBlockRotation(t *testing.T) {
	cfg := config.DefaultWALConfig()

	w, err := NewWAL(cfg, 4096)
	if err != nil {
		t.Fatal(err)
	}

	w.currentBlockIndex = 15
	w.currentBlockOffset = 4096

	w.nextBlock()

	if w.currentSegmentIndex != 1 {
		t.Errorf("expected segment 1, got %d", w.currentSegmentIndex)
	}

	if w.currentBlockIndex != 0 {
		t.Errorf("expected block 0, got %d", w.currentBlockIndex)
	}

	if w.currentBlockOffset != 0 {
		t.Errorf("expected offset 0, got %d", w.currentBlockOffset)
	}
}

func TestWALRecordLimit(t *testing.T) {
	cfg := config.DefaultWALConfig()

	w, err := NewWAL(cfg, 4096)
	if err != nil {
		t.Fatal(err)
	}

	w.currentRecordCount = cfg.MaxRecordsPerSegment

	w.prepareForNewRecord()

	if w.currentSegmentIndex != 1 {
		t.Errorf("expected segment 1, got %d", w.currentSegmentIndex)
	}

	if w.currentRecordCount != 0 {
		t.Errorf("expected record count 0, got %d", w.currentRecordCount)
	}
}
