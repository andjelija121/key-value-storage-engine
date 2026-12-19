package wal

import (
	"fmt"
	"os"
	"sort"
	"strconv"
	"strings"
)

type WALPosition struct { //Ova struktura predstavlja fizičku poziciju unutar WAL-a,Pronalaženje posljednje validne granice zapisa
	SegmentIndex int
	BlockIndex   int
	Offset       int
}

func (w *WAL) findSegments() ([]int, error) {
	entries, err := os.ReadDir(w.config.Directory) //Ova funkcija vraća stavke iz WAL direktorijuma.
	if err != nil {
		if os.IsNotExist(err) {
			return []int{}, nil
		}
		return nil, fmt.Errorf(
			"reading WAL directory: %w", err,
		)
	}
	segments := make([]int, 0)
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}

		name := entry.Name()
		if !strings.HasPrefix(name, "segment_") || !strings.HasSuffix(name, ".wal") {

			continue
		}

		indexStr := strings.TrimPrefix(name, "segment_")
		indexStr = strings.TrimSuffix(indexStr, ".wal")
		index, err := strconv.Atoi(indexStr) //pretvara tekst "000012" u cijeli broj 12
		if err != nil || index < 0 {
			continue
		}
		segments = append(segments, index)
	}
	sort.Ints(segments)
	return segments, nil
}

func (w *WAL) recoverState(segments []int) error {
	lastValidPosition := WALPosition{}
	incompleteStartSegment := -1

	var previousRecordID uint64
	var hasPreviousRecord bool
	assembler := &RecordAssembler{}

	w.recordCounts = make(map[int]int) //Brojači su ranije postojali samo u RAM-u. Nakon restartovanja nemamo njihove vrijednosti.
	w.lastSequenceNo = 0

	for _, segmentIndex := range segments {
		path := w.segmentPath(segmentIndex)

		info, err := os.Stat(path)
		if err != nil {
			return fmt.Errorf("stat segment: %w", err)
		}

		if info.Size()%int64(w.blockSize) != 0 {
			return fmt.Errorf(
				"segment %d contains incomplete block",
				segmentIndex,
			)
		}

		blockCount := int(info.Size() / int64(w.blockSize))

		if blockCount > w.config.SegmentSizeBlocks {
			return fmt.Errorf(
				"segment %d exceeds maximum blocks",
				segmentIndex,
			)
		}

		for blockIndex := 0; blockIndex < blockCount; blockIndex++ {
			block, err := w.bm.ReadBlock(path, blockIndex)
			if err != nil {
				return err
			}

			fragments, err := ReadFragmentsFromBlock(block)
			if err != nil {
				return fmt.Errorf(
					"segment %d, block %d: %w",
					segmentIndex, blockIndex, err,
				)
			}

			offset := 0

			for _, fragment := range fragments {

				// Racunamo velicinu fragmenta i pomjeramo offset.
				fragmentSize := FragmentHeaderSize +
					len(fragment.Data) + CanarySize

				offset += fragmentSize

				// Logicki zapis brojimo samo u segmentu
				// u kojem je zapocet.
				if fragment.Type == FragmentFull ||
					fragment.Type == FragmentFirst {
					w.recordCounts[segmentIndex]++
				}
				if fragment.Type == FragmentFirst {
					incompleteStartSegment = segmentIndex
				}

				// Dodajemo fragment u assembler.
				data, complete, err := assembler.AddFragment(fragment)
				if err != nil {
					return err
				}

				if complete {
					// Provjeravamo ispravnost kompletnog Record-a.
					if _, err := Deserialize(data); err != nil {
						return err
					}

					// ID-jevi moraju biti rastuci.
					if hasPreviousRecord &&
						fragment.RecordID <= previousRecordID {
						return fmt.Errorf(
							"record IDs are not increasing",
						)
					}

					previousRecordID = fragment.RecordID
					hasPreviousRecord = true
					w.lastSequenceNo = fragment.RecordID

					// Pamtimo poziciju iza posljednjeg
					// kompletnog i validnog zapisa.
					lastValidPosition = WALPosition{
						SegmentIndex: segmentIndex,
						BlockIndex:   blockIndex,
						Offset:       offset,
					}
					incompleteStartSegment = -1
				}
			}

			// Pozicija iza posljednjeg fragmenta.
			if segmentIndex == segments[len(segments)-1] {
				w.currentBlockIndex = blockIndex
				w.currentBlockOffset = offset
			}
		}
	}

	/*if assembler.active {
		return fmt.Errorf("incomplete record at end of WAL") //odbija da otvori wal Međutim, ne želimo da izgubimo sve prethodne validne zapise samo zato što je posljednji zapis ostao nedovršen.
	}*/

	if assembler.active {
		if incompleteStartSegment >= 0 {
			w.recordCounts[incompleteStartSegment]--
		}

		if !hasPreviousRecord {
			// Nema nijednog kompletnog zapisa.
			// Posljednja validna pozicija je
			// pocetak prvog postojeceg segmenta.
			lastValidPosition = WALPosition{
				SegmentIndex: segments[0],
				BlockIndex:   0,
				Offset:       0,
			}
		}

		return w.repairIncompleteTail(
			segments,
			lastValidPosition,
		)
	}

	w.currentSegmentIndex = segments[len(segments)-1]
	w.currentRecordCount = w.recordCounts[w.currentSegmentIndex]

	return nil

}

func (w *WAL) repairIncompleteTail(
	segments []int,
	lastValidPosition WALPosition,
) error {

	// 1. Segment u kojem se nalazi
	// posljednji kompletan zapis.
	path := w.segmentPath(lastValidPosition.SegmentIndex)

	// 2. Citamo blok u kojem se taj zapis zavrsio.
	block, err := w.bm.ReadBlock(
		path,
		lastValidPosition.BlockIndex,
	)
	if err != nil {
		return err
	}

	// 3. Brisemo sve bajtove iza posljednjeg
	// kompletnog zapisa.
	for i := lastValidPosition.Offset; i < w.blockSize; i++ {
		block[i] = 0
	}

	// 4. Upisujemo ocisceni blok.
	if err := w.bm.WriteBlock(
		path,
		lastValidPosition.BlockIndex,
		block,
	); err != nil {
		return err
	}

	// 5. Uklanjamo naredne blokove iz istog segmenta.
	newSize := int64(
		lastValidPosition.BlockIndex+1,
	) * int64(w.blockSize)

	if err := w.bm.TruncateFile(path, newSize); err != nil {
		return err
	}

	// 6. Brisemo sve naredne segmente.
	for _, segmentIndex := range segments {
		if segmentIndex <= lastValidPosition.SegmentIndex {
			continue
		}

		if err := w.bm.DeleteFile(
			w.segmentPath(segmentIndex),
		); err != nil {
			return err
		}
	}

	// 7. Vracamo poziciju za nastavak upisa.
	w.currentSegmentIndex = lastValidPosition.SegmentIndex
	w.currentBlockIndex = lastValidPosition.BlockIndex
	w.currentBlockOffset = lastValidPosition.Offset
	w.currentRecordCount =
		w.recordCounts[w.currentSegmentIndex]

	return w.bm.Sync(path)
}
