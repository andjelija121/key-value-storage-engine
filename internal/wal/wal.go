package wal

import (
	"fmt"
	"sync"

	"napredni_projekat/internal/config"
	
    "napredni_projekat/internal/blockmanager"
)


type WAL struct {
	config config.WALConfig

	blockSize           int
	currentSegmentIndex int
	currentBlockIndex   int
	currentBlockOffset  int    //Broj zauzetih bajtova u trenutnom bloku
	currentRecordCount  int    //Broj logičkih zapisa započetih u segmentu
	lastSequenceNo      uint64 //Posljednji dodijeljeni RecordID

	lock sync.Mutex //Sprečava da dvije gorutine istovremeno mijenjaju stanje WAL-a

}

func NewWAL(cfg config.WALConfig, blockSize int) (*WAL, error) {
	if blockSize <= FragmentHeaderSize+CanarySize {
		return nil, fmt.Errorf("block size is too small")
	}
	if cfg.SegmentSizeBlocks <= 0 {
		return nil, fmt.Errorf("segment size must be positive")
	}
	if cfg.MaxRecordsPerSegment <= 0 {
		return nil, fmt.Errorf("max records per segment must be positive")
	}
	wal := &WAL{
		config:              cfg,
		blockSize:           blockSize,
		currentSegmentIndex: 0,
		currentBlockIndex:   0,
		currentBlockOffset:  0,
		currentRecordCount:  0,
		lastSequenceNo:      0,
	}

	return wal, nil
}

// Funkcija za prelazak na novi blok
func (w *WAL) nextBlock() {
	w.currentBlockIndex++
	w.currentBlockOffset = 0
	if w.currentBlockIndex >= w.config.SegmentSizeBlocks {
		w.nextSegment()
	}
}

// Funkcija za prelazak na novi segment
func (w *WAL) nextSegment() {
	w.currentSegmentIndex++
	w.currentBlockIndex = 0
	w.currentBlockOffset = 0
	w.currentRecordCount = 0
}

//Funkcija koja provjerava možemo li započeti novi zapis

func (w *WAL) prepareForNewRecord() {
	if w.currentRecordCount >= w.config.MaxRecordsPerSegment {
		w.nextSegment()
	}
} //Ovu funkciju ćemo pozivati prije započinjanja novog logičkog zapisa, a ne prije svakog fragmenta.Zašto?Zamisli da zapis 100 počne u segmentu 0, a završi u segmentu 1.To je dozvoljeno.Ali zapis 101 ne smije započeti u segmentu 0, jer je tamo već započelo 100 zapisa.

func (w *WAL) availableSpace() int {
	return w.blockSize - w.currentBlockOffset
}

// ne upisuje vec azurira poziciju
func (w *WAL) appendFragmentPosition(fragmentSize int) error {
	if fragmentSize > w.blockSize {
		return fmt.Errorf("fragment is larger than block")
	}

	if fragmentSize > w.availableSpace() {
		return fmt.Errorf("fragment does not fit in current block")
	}

	w.currentBlockOffset += fragmentSize

	return nil

}
