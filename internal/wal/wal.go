package wal

import (
	"fmt"
	"sync"

	"napredni_projekat/internal/config"

	"napredni_projekat/internal/blockmanager"
	"path/filepath"
)

type WAL struct {
	config config.WALConfig

	blockSize           int
	currentSegmentIndex int
	currentBlockIndex   int
	currentBlockOffset  int    //Broj zauzetih bajtova u trenutnom bloku
	currentRecordCount  int    //Broj logičkih zapisa započetih u segmentu
	lastSequenceNo      uint64 //Posljednji dodijeljeni RecordID

	lock   sync.Mutex //Sprečava da dvije gorutine istovremeno mijenjaju stanje WAL-a
	bm     *blockmanager.BlockManager
	failed bool //da li je prethodni upis ostavio WAL u potencijalno nekonzistentnom stanju.

	recordCounts map[int]int //indeks segmenta -> broj zapisa započetih u segmentu
}

func NewWAL( //- Ako segmenti ne postoje, kreira novi WAL.
			//- Ako segmenti postoje, čita ih i rekonstruiše stanje.
	cfg config.WALConfig,
	bm *blockmanager.BlockManager,
) (*WAL, error) {

	if bm == nil {
		return nil, fmt.Errorf("block manager is nil")
	}

	if cfg.SegmentSizeBlocks <= 0 {
		return nil, fmt.Errorf(
			"segment size blocks must be positive",
		)
	}

	if cfg.MaxRecordsPerSegment <= 0 {
		return nil, fmt.Errorf(
			"max records per segment must be positive",
		)
	}

	w := &WAL{
		config:       cfg,
		blockSize:    bm.BlockSize(),
		bm:           bm,
		recordCounts: make(map[int]int),
	}

	segments, err := w.findSegments()
	if err != nil {
		return nil, err
	}

	if len(segments) == 0 {
		// Prvo pokretanje aplikacije.
		if err := w.bm.CreateFile(w.segmentPath(0)); err != nil {
			return nil, fmt.Errorf(
				"creating initial WAL segment: %w", err,
			)
		}

		return w, nil
	}

	// Postojeci WAL zahtijeva recovery.
	if err := w.recoverState(segments); err != nil {
    return nil, fmt.Errorf(
        "WAL recovery failed: %w", err,
    )
}

return w, nil
}

// Funkcija za prelazak na novi blok
func (w *WAL) nextBlock() error {
	if w.currentBlockIndex+1 >= w.config.SegmentSizeBlocks {
		return w.nextSegment()
	}

	w.currentBlockIndex++
	w.currentBlockOffset = 0

	return nil
}

// Funkcija za prelazak na novi segment
func (w *WAL) nextSegment() error {
	nextIndex := w.currentSegmentIndex + 1
	nextPath := w.segmentPath(nextIndex)

	if err := w.bm.CreateFile(nextPath); err != nil {
		return fmt.Errorf("creating WAL segment: %w", err)
	}

	w.currentSegmentIndex = nextIndex
	w.currentBlockIndex = 0
	w.currentBlockOffset = 0

	w.currentRecordCount = w.recordCounts[w.currentSegmentIndex]

	return nil
}

//Funkcija koja provjerava možemo li započeti novi zapis

func (w *WAL) prepareForNewRecord() error {
	if w.recordCounts[w.currentSegmentIndex] >= w.config.MaxRecordsPerSegment {
		if err := w.padCurrentBlock(); err != nil {
			return err
		}

		return w.nextSegment()
	}

	return nil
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

func (w *WAL) segmentPath(index int) string {
	filename := fmt.Sprintf("segment_%06d.wal", index)

	return filepath.Join(w.config.Directory, filename)
}
func (w *WAL) loadCurrentBlock() ([]byte, error) {
	if w.currentBlockOffset == 0 {
		return w.bm.NewEmptyBlock(), nil
	}

	path := w.segmentPath(w.currentSegmentIndex)

	return w.bm.ReadBlock(path, w.currentBlockIndex)
}
func (w *WAL) writeFragment(data []byte) error {
	if len(data) > w.availableSpace() {
		return fmt.Errorf("fragment does not fit in current block")
	}

	block, err := w.loadCurrentBlock()
	if err != nil {
		return err
	}

	start := w.currentBlockOffset
	end := start + len(data)

	copy(block[start:end], data)

	path := w.segmentPath(w.currentSegmentIndex)

	if err := w.bm.WriteBlock(
		path,
		w.currentBlockIndex,
		block,
	); err != nil {
		return err
	}

	return w.appendFragmentPosition(len(data))
}

// Kreira novi segment ako ne postoji
func (w *WAL) createCurrentSegment() error {
	return w.bm.CreateFile(
		w.segmentPath(w.currentSegmentIndex),
	)
}

func (w *WAL) Append(record *Record) (err error) {
	w.lock.Lock()
	defer w.lock.Unlock()

	if w.failed {
		return fmt.Errorf("WAL requires recovery after failed append")
	}

	if record == nil {
		return fmt.Errorf("record is nil")
	}

	// 1. Serijalizacija logickog zapisa.
	recordData, err := record.Serialize()
	if err != nil {
		return err
	}

	// Od ovog trenutka neuspjeh moze ostaviti
	// djelimicno izmijenjeno stanje na disku.
	defer func() {
		if err != nil {
			w.failed = true
		}
	}()

	modifiedSegments := make(map[string]bool)

	// 2. Provjera ogranicenja broja zapisa.
	if w.currentRecordCount >= w.config.MaxRecordsPerSegment {
		if w.currentBlockOffset > 0 {
			path := w.segmentPath(w.currentSegmentIndex)

			if err = w.padCurrentBlock(); err != nil {
				return err
			}

			modifiedSegments[path] = true
		}

		if err = w.nextSegment(); err != nil {
			return err
		}
	}

	// 3. Dodjeljivanje RecordID-a.
	recordID := w.lastSequenceNo + 1

	remainingData := recordData
	isFirst := true

	// 4. Fragmentacija i upis.
	for len(remainingData) > 0 {
		available := w.availableSpace()

		// Nedovoljno prostora za najmanji fragment.
		if available < FragmentHeaderSize+CanarySize+1 {
			if w.currentBlockOffset > 0 {
				path := w.segmentPath(w.currentSegmentIndex)

				if err = w.padCurrentBlock(); err != nil {
					return err
				}

				modifiedSegments[path] = true
			}

			if err = w.nextBlock(); err != nil {
				return err
			}

			continue
		}

		fragment, consumed, createErr := CreateFragment(
			remainingData,
			recordID,
			available,
			isFirst,
		)
		if createErr != nil {
			return createErr
		}

		serialized, serializeErr := fragment.SerializeFragment()
		if serializeErr != nil {
			return serializeErr
		}

		path := w.segmentPath(w.currentSegmentIndex)

		if err = w.writeFragment(serialized); err != nil {
			return err
		}

		modifiedSegments[path] = true

		// Brojimo samo prvi fragment logickog zapisa.
		if isFirst {

			w.recordCounts[w.currentSegmentIndex]++
			w.currentRecordCount = w.recordCounts[w.currentSegmentIndex]
		}
		remainingData = remainingData[consumed:]
		isFirst = false
	}

	// 5. Sinhronizacija izmijenjenih segmenata.
	if w.config.SyncOnWrite {
		if err = w.syncSegments(modifiedSegments); err != nil {
			return err
		}
	}

	// 6. Azuriranje posljednjeg RecordID-a.
	w.lastSequenceNo = recordID

	return nil
}

func (w *WAL) padCurrentBlock() error {
	if w.currentBlockOffset == 0 {
		return nil
	}

	block, err := w.loadCurrentBlock()
	if err != nil {
		return err
	}

	// Popunjavamo preostali prostor nulama.
	for i := w.currentBlockOffset; i < w.blockSize; i++ {
		block[i] = 0
	}

	path := w.segmentPath(w.currentSegmentIndex)

	if err := w.bm.WriteBlock(
		path,
		w.currentBlockIndex,
		block,
	); err != nil {
		return err
	}

	return nil
}
func (w *WAL) syncSegments(paths map[string]bool) error {
	for path := range paths {
		if err := w.bm.Sync(path); err != nil {
			return fmt.Errorf("syncing WAL segment %s: %w", path, err)
		}
	}

	return nil
}
