package wal

import "fmt"

func CreateFragment(
	recordData []byte,
	recordID uint64,
	availableSpace int,
	isFirst bool,
) (*Fragment, int, error) {
	// Koliko prostora zauzimaju zaglavlje i canary
	overhead := FragmentHeaderSize + CanarySize

	// Mora stati barem jedan bajt podataka
	if availableSpace <= overhead {
		return nil, 0, fmt.Errorf("not enough space for fragment")
	}
	if len(recordData) == 0 {
		return nil, 0, fmt.Errorf("no record data to fragment")
	}

	// Maksimalna kolicina podataka koja moze stati
	maxPayloadSize := availableSpace - overhead

	// Odredjujemo koliko bajtova cemo uzeti
	payloadSize := min(len(recordData), maxPayloadSize)

	// Provjeravamo da li je ovo posljednji dio
	isLast := payloadSize == len(recordData)
	var fragmentType FragmentType
	switch {
	case isFirst && isLast:
		fragmentType = FragmentFull

	case isFirst:
		fragmentType = FragmentFirst

	case isLast:
		fragmentType = FragmentLast

	default:
		fragmentType = FragmentMiddle
	}
	// Kopiramo podatke fragmenta
	payload := make([]byte, payloadSize)
	copy(payload, recordData[:payloadSize])

	fragment := &Fragment{
		Type:     fragmentType,
		RecordID: recordID,
		Length:   uint32(payloadSize),
		Data:     payload,
	}

	return fragment, payloadSize, nil
}

func SplitRecordIntoBlocks(
	recordData []byte,
	recordID uint64,
	blockSize int,
	firstBlockOffset int,
) ([][]byte, error) {

	if blockSize <= FragmentHeaderSize+CanarySize {
		return nil, fmt.Errorf("block size is too small")
	}

	if firstBlockOffset < 0 || firstBlockOffset > blockSize {
		return nil, fmt.Errorf("invalid block offset")
	}

	if len(recordData) == 0 {
		return nil, fmt.Errorf("record data is empty")
	}

	var blocks [][]byte

	// Prvi blok moze biti djelimicno popunjen.
	// Funkcija vraca samo nove bajtove za taj blok.
	currentBlock := make([]byte, 0, blockSize-firstBlockOffset)
	currentOffset := firstBlockOffset

	remainingData := recordData
	isFirst := true

	for len(remainingData) > 0 {

		availableSpace := blockSize - currentOffset

		// Nema prostora za fragment sa bar 1 B podataka.
		if availableSpace < FragmentHeaderSize+CanarySize+1 {

			// Padding do kraja bloka
			currentBlock = append(
				currentBlock,
				make([]byte, availableSpace)...,
			)

			blocks = append(blocks, currentBlock)

			// Prelazimo na novi blok
			currentBlock = make([]byte, 0, blockSize)
			currentOffset = 0
			continue
		}

		fragment, consumed, err := CreateFragment(
			remainingData,
			recordID,
			availableSpace,
			isFirst,
		)
		if err != nil {
			return nil, err
		}

		serialized, err := fragment.SerializeFragment()
		if err != nil {
			return nil, err
		}

		// Dodajemo fragment u trenutni blok
		currentBlock = append(currentBlock, serialized...)
		currentOffset += len(serialized)

		// Uklanjamo vec obradjene bajtove
		remainingData = remainingData[consumed:]

		isFirst = false
	}

	// Posljednji blok ne popunjavamo paddingom
	// jer se u njega mogu dodavati novi zapisi.
	if len(currentBlock) > 0 {
		blocks = append(blocks, currentBlock)
	}

	return blocks, nil
}
