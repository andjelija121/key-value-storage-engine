package wal

import (
	"encoding/binary"
	"fmt"
	"os"
)

type RecordAssembler struct {
	recordID uint64
	data     []byte
	active   bool
}

func (a *RecordAssembler) AddFragment(
	fragment *Fragment,
) ([]byte, bool, error) {

	switch fragment.Type {

	case FragmentFull:
		if a.active {
			return nil, false,
				fmt.Errorf("unexpected FULL fragment")
		}

		return fragment.Data, true, nil

	case FragmentFirst:
		if a.active {
			return nil, false,
				fmt.Errorf("previous record is incomplete")
		}

		a.recordID = fragment.RecordID
		a.data = append([]byte(nil), fragment.Data...)
		a.active = true

		return nil, false, nil

	case FragmentMiddle:
		if !a.active {
			return nil, false,
				fmt.Errorf("MIDDLE without FIRST")
		}

		if fragment.RecordID != a.recordID {
			return nil, false,
				fmt.Errorf("record ID mismatch")
		}

		a.data = append(a.data, fragment.Data...)

		return nil, false, nil

	case FragmentLast:
		if !a.active {
			return nil, false,
				fmt.Errorf("LAST without FIRST")
		}

		if fragment.RecordID != a.recordID {
			return nil, false,
				fmt.Errorf("record ID mismatch")
		}

		a.data = append(a.data, fragment.Data...)

		completeRecord := a.data

		a.data = nil
		a.active = false
		a.recordID = 0

		return completeRecord, true, nil

	default:
		return nil, false,
			fmt.Errorf("unknown fragment type")
	}
}

func isZeroPadding(data []byte) bool {
	for _, b := range data {
		if b != 0 {
			return false
		}
	}
	return true
}

// ReadFragmentsFromBlock cita sve fragmente iz jednog bloka.
func ReadFragmentsFromBlock(block []byte) ([]*Fragment, error) {
	fragments := make([]*Fragment, 0)

	offset := 0 //offset pokazuje na početak sljedećeg fragmenta

	for offset < len(block) {
		remaining := len(block) - offset //računa koliko nam je još bajtova ostalo do kraja trenutnog bloka, počevši od pozicije offset

		// Ako nema dovoljno mjesta za header,
		// ostatak bloka mora biti padding.
		if remaining < FragmentHeaderSize {
			for _, b := range block[offset:] {
				if b != 0 {
					return nil, fmt.Errorf("invalid block padding")
				}
			}
			break
		}

		// Nula oznacava pocetak paddinga.
		if isZeroPadding(block[offset:]) {
			break
		}

		// Length se nalazi poslije CRC polja.
		length := binary.LittleEndian.Uint32(
			block[offset+4 : offset+8],
		)

		fragmentSize := FragmentHeaderSize +
			int(length) +
			CanarySize ////Za svaki fragment čitamo Length iz njegovog headera i računamo:FragmentSize=17+Length+4

		if fragmentSize > remaining {
			return nil, fmt.Errorf(
				"fragment exceeds block boundary",
			)
		}

		//Zatim pomjeramo offset za tu veličinu
		fragmentData := block[offset : offset+fragmentSize]

		fragment, err := DeserializeFragment(fragmentData)
		if err != nil {
			return nil, err
		}

		fragments = append(fragments, fragment)

		offset += fragmentSize
	}

	return fragments, nil
}

func (w *WAL) ReadRecords() ([]*Record, error) {
	w.lock.Lock()
	defer w.lock.Unlock()

	records := make([]*Record, 0)
	assembler := &RecordAssembler{}

	// Prolazimo kroz sve segmente.
	for segmentIndex := 0; segmentIndex <= w.currentSegmentIndex; segmentIndex++ {
		path := w.segmentPath(segmentIndex)

		// Provjeravamo velicinu segmenta.
		info, err := os.Stat(path)
		if err != nil {
			return nil, fmt.Errorf("reading segment info: %w", err)
		}

		// Racunamo koliko blokova postoji u fajlu.
		blockCount := int(
			(info.Size() + int64(w.blockSize) - 1) /
				int64(w.blockSize),
		)

		if blockCount > w.config.SegmentSizeBlocks {
			return nil, fmt.Errorf(
				"segment %d exceeds configured size",
				segmentIndex,
			)
		}

		for blockIndex := 0; blockIndex < blockCount; blockIndex++ {
			block, err := w.bm.ReadBlock(path, blockIndex)
			if err != nil {
				return nil, fmt.Errorf(
					"reading segment %d block %d: %w",
					segmentIndex, blockIndex, err,
				)
			}

			fragments, err := ReadFragmentsFromBlock(block)
			if err != nil {
				return nil, fmt.Errorf(
					"parsing segment %d block %d: %w",
					segmentIndex, blockIndex, err,
				)
			}

			for _, fragment := range fragments {
				data, complete, err := assembler.AddFragment(fragment)
				if err != nil {
					return nil, fmt.Errorf(
						"assembling record: %w", err,
					)
				}

				if !complete {
					continue
				}

				record, err := Deserialize(data)
				if err != nil {
					return nil, fmt.Errorf(
						"deserializing record: %w", err,
					)
				}

				records = append(records, record)
			}
		}
	}

	if assembler.active {
		return nil, fmt.Errorf(
			"incomplete record at end of WAL",
		)
	}

	return records, nil
}
