package wal

import (
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"bytes"
	"napredni_projekat/internal/blockmanager"
	"napredni_projekat/internal/config"
)

func TestFindSegments(t *testing.T) {
	dir := t.TempDir()

	names := []string{
		"segment_000002.wal",
		"segment_000000.wal",
		"segment_000001.wal",
		"notes.txt",
	}

	for _, name := range names {
		path := filepath.Join(dir, name)

		if err := os.WriteFile(path, []byte{}, 0644); err != nil {
			t.Fatal(err)
		}
	}

	w := &WAL{
		config: config.WALConfig{
			Directory: dir,
		},
	}

	segments, err := w.findSegments()
	if err != nil {
		t.Fatal(err)
	}

	expected := []int{0, 1, 2}

	if !reflect.DeepEqual(segments, expected) {
		t.Fatalf(
			"expected %v, got %v",
			expected, segments,
		)
	}
}

/*
Ovim testom provjeravamo da:
- Novi WAL možemo normalno kreirati.
- Možemo upisati zapis.
- Ponovno otvaranje istog WAL-a ne prepisuje postojeće podatke.
*/
func TestNewWALWithExistingSegments(t *testing.T) {
	dir := t.TempDir()

	cfg := config.DefaultWALConfig()
	cfg.Directory = dir

	bm, err := blockmanager.NewBlockManager(4096, 10)
	if err != nil {
		t.Fatal(err)
	}

	// Prvo pokretanje.
	w, err := NewWAL(cfg, bm)
	if err != nil {
		t.Fatal(err)
	}

	record := &Record{
		Timestamp: 100,
		Key:       []byte("ime"),
		Value:     []byte("Ana"),
	}

	if err := w.Append(record); err != nil {
		t.Fatal(err)
	}

	// Simulacija ponovnog pokretanja aplikacije.
	_, err = NewWAL(cfg, bm)

	if err == nil {
		t.Fatal(
			"expected recovery-required error for existing WAL",
		)
	}
}

func TestRecoverState(t *testing.T) {
	dir := t.TempDir()

	cfg := config.DefaultWALConfig()
	cfg.Directory = dir
	cfg.SegmentSizeBlocks = 2
	cfg.MaxRecordsPerSegment = 10

	bm, err := blockmanager.NewBlockManager(4096, 10)
	if err != nil {
		t.Fatal(err)
	}

	w, err := NewWAL(cfg, bm)
	if err != nil {
		t.Fatal(err)
	}

	for i := 0; i < 3; i++ {
		record := &Record{
			Timestamp: uint64(i + 1),
			Key:       []byte("key"),
			Value:     []byte("value"),
		}

		if err := w.Append(record); err != nil {
			t.Fatal(err)
		}
	}

	// Simuliramo novi WAL objekat nakon restartovanja.
	recovered := &WAL{
		config:    cfg,
		blockSize: bm.BlockSize(),
		bm:        bm,
	}

	segments, err := recovered.findSegments()
	if err != nil {
		t.Fatal(err)
	}

	if err := recovered.recoverState(segments); err != nil {
		t.Fatal(err)
	}

	if recovered.lastSequenceNo != 3 {
		t.Fatalf(
			"expected sequence 3, got %d",
			recovered.lastSequenceNo,
		)
	}

	if recovered.recordCounts[0] != 3 {
		t.Fatalf(
			"expected 3 records, got %d",
			recovered.recordCounts[0],
		)
	}

	if recovered.currentBlockOffset <= 0 {
		t.Fatal("invalid recovered block offset")
	}
}

/*Napomena: ovaj test koristi isti Block Manager kao prije restartovanja. Kasnije ćemo dodati test sa potpuno novim Block Manager-om da bismo provjerile stvarno ponovno otvaranje sa diska, bez oslanjanja na postojeći LRU keš.*/
func TestWALRecoveryAndAppend(t *testing.T) { //simulirale smo gašenje aplikacije, njeno ponovno pokretanje i nastavak upisa u postojeći WAL.
	dir := t.TempDir()

	cfg := config.DefaultWALConfig()
	cfg.Directory = dir
	cfg.SegmentSizeBlocks = 2
	cfg.MaxRecordsPerSegment = 10

	bm, err := blockmanager.NewBlockManager(4096, 10)
	if err != nil {
		t.Fatal(err)
	}

	// Prvo pokretanje aplikacije.
	w1, err := NewWAL(cfg, bm)
	if err != nil {
		t.Fatal(err)
	}

	for i := 0; i < 3; i++ { //U ovom trenutku podaci postoje na dva načina
		//Na disku: serijalizovani zapisi unutar WAL segmenta
		//U RAM-u: objekat w1 pamti gdje je posljednji upis i koji je posljednji RecordID
		record := &Record{
			Timestamp: uint64(i + 1),
			Key:       []byte("key"),
			Value:     []byte("value"),
		}

		if err := w1.Append(record); err != nil {
			t.Fatal(err)
		}
	}

	// Simulacija restartovanja aplikacije.
	w2, err := NewWAL(cfg, bm) //Mi ne gasimo stvarno aplikaciju, već kreiramo novi WAL objekat w2, koji ne nasljeđuje polja iz w1
	if err != nil {            /*Šta NewWAL() sada radi?
		1. Poziva findSegments() i pronalazi segment_000000.wal.
		2. Pošto segment postoji, poziva recoverState().
		3. Čita blokove preko Block Manager-a.
		4. Rekonstruiše zapise i njihovu fizičku poziciju.
		5. Obnavlja lastSequenceNo = 3 i recordCounts[0] = 3.*/
		t.Fatal(err) //Dakle, w2 nije dobio podatke od w1 direktno, nego je stanje rekonstruisao iz WAL segmenta.
	}

	if w2.lastSequenceNo != 3 {
		t.Fatalf(
			"expected last sequence 3, got %d",
			w2.lastSequenceNo,
		)
	}

	// Upis novog zapisa nakon recovery-ja.
	err = w2.Append(&Record{
		Timestamp: 4,
		Key:       []byte("new"),
		Value:     []byte("record"),
	})
	if err != nil {
		t.Fatal(err)
	}

	records, err := w2.ReadRecords()
	if err != nil {
		t.Fatal(err)
	}

	if len(records) != 4 {
		t.Fatalf(
			"expected 4 records, got %d",
			len(records),
		)
	}

	if string(records[3].Key) != "new" {
		t.Fatal("fourth record was not recovered")
	}
}

// ovaj test pokriva nepotpun FIRST fragment u posljednjem bloku
func TestRepairIncompleteTail(t *testing.T) {
	dir := t.TempDir()

	cfg := config.DefaultWALConfig()
	cfg.Directory = dir
	cfg.SegmentSizeBlocks = 2
	cfg.MaxRecordsPerSegment = 10

	bm1, err := blockmanager.NewBlockManager(4096, 10)
	if err != nil {
		t.Fatal(err)
	}

	w1, err := NewWAL(cfg, bm1)
	if err != nil {
		t.Fatal(err)
	}

	// 1. Upisujemo dva kompletna zapisa.
	for i := 1; i <= 2; i++ {
		record := &Record{
			Timestamp: uint64(i),
			Key:       []byte(fmt.Sprintf("key%d", i)),
			Value:     []byte("value"),
		}

		if err := w1.Append(record); err != nil {
			t.Fatal(err)
		}
	}

	// 2. Simuliramo nepotpun treci zapis.
	// Pravimo FIRST fragment bez LAST fragmenta.
	fragment := &Fragment{
		Type:     FragmentFirst,
		RecordID: 3,
		Data:     []byte("incomplete record"),
	}

	fragmentBytes, err := fragment.SerializeFragment()
	if err != nil {
		t.Fatal(err)
	}

	path := w1.segmentPath(w1.currentSegmentIndex)

	block, err := bm1.ReadBlock(
		path,
		w1.currentBlockIndex,
	)
	if err != nil {
		t.Fatal(err)
	}

	offset := w1.currentBlockOffset
	if offset+len(fragmentBytes) > len(block) {
		t.Fatal("fragment does not fit in block")
	}

	copy(block[offset:], fragmentBytes)

	if err := bm1.WriteBlock(
		path,
		w1.currentBlockIndex,
		block,
	); err != nil {
		t.Fatal(err)
	}

	if err := bm1.Sync(path); err != nil {
		t.Fatal(err)
	}

	// 3. Simuliramo restart novim Block Manager-om.
	bm2, err := blockmanager.NewBlockManager(4096, 10)
	if err != nil {
		t.Fatal(err)
	}

	w2, err := NewWAL(cfg, bm2)
	if err != nil {
		t.Fatalf("recovery failed: %v", err)
	}

	// 4. Recovery mora zadrzati prva dva zapisa.
	if w2.lastSequenceNo != 2 {
		t.Fatalf(
			"expected lastSequenceNo=2, got %d",
			w2.lastSequenceNo,
		)
	}

	records, err := w2.ReadRecords()
	if err != nil {
		t.Fatal(err)
	}

	if len(records) != 2 {
		t.Fatalf(
			"expected 2 recovered records, got %d",
			len(records),
		)
	}

	// 5. Nastavljamo upis poslije recovery-ja.
	err = w2.Append(&Record{
		Timestamp: 3,
		Key:       []byte("new-key"),
		Value:     []byte("new-value"),
	})
	if err != nil {
		t.Fatal(err)
	}

	// 6. Provjeravamo sva tri zapisa.
	records, err = w2.ReadRecords()
	if err != nil {
		t.Fatal(err)
	}

	if len(records) != 3 {
		t.Fatalf(
			"expected 3 records, got %d",
			len(records),
		)
	}

	if string(records[2].Key) != "new-key" {
		t.Fatal("new record was not appended correctly")
	}

	if w2.lastSequenceNo != 3 {
		t.Fatalf(
			"expected lastSequenceNo=3, got %d",
			w2.lastSequenceNo,
		)
	}
}

//kada nepotpun zapis prelazi iz jednog WAL segmenta u drugi.

func TestRepairIncompleteTailAcrossSegments(t *testing.T) {
	dir := t.TempDir()

	cfg := config.DefaultWALConfig()
	cfg.Directory = dir
	cfg.SegmentSizeBlocks = 1
	cfg.MaxRecordsPerSegment = 10

	bm1, err := blockmanager.NewBlockManager(4096, 10)
	if err != nil {
		t.Fatal(err)
	}

	w1, err := NewWAL(cfg, bm1)
	if err != nil {
		t.Fatal(err)
	}

	// 1. Upisujemo jedan kompletan zapis.
	err = w1.Append(&Record{
		Timestamp: 1,
		Key:       []byte("key1"),
		Value:     []byte("value1"),
	})
	if err != nil {
		t.Fatal(err)
	}

	// 2. Pravimo FIRST fragment nepotpunog zapisa.
	first := &Fragment{
		Type:     FragmentFirst,
		RecordID: 2,
		Data:     bytes.Repeat([]byte("A"), 1000),
	}

	firstBytes, err := first.SerializeFragment()
	if err != nil {
		t.Fatal(err)
	}

	// Upisujemo FIRST iza prvog zapisa.
	path0 := w1.segmentPath(0)

	block0, err := bm1.ReadBlock(path0, 0)
	if err != nil {
		t.Fatal(err)
	}

	offset := w1.currentBlockOffset

	if offset+len(firstBytes) > len(block0) {
		t.Fatal("FIRST fragment does not fit")
	}

	copy(block0[offset:], firstBytes)

	if err := bm1.WriteBlock(path0, 0, block0); err != nil {
		t.Fatal(err)
	}

	// 3. Kreiramo drugi segment.
	path1 := w1.segmentPath(1)

	if err := bm1.CreateFile(path1); err != nil {
		t.Fatal(err)
	}

	// 4. Upisujemo MIDDLE fragment u drugi segment.
	middle := &Fragment{
		Type:     FragmentMiddle,
		RecordID: 2,
		Data:     bytes.Repeat([]byte("B"), 1000),
	}

	middleBytes, err := middle.SerializeFragment()
	if err != nil {
		t.Fatal(err)
	}

	block1 := bm1.NewEmptyBlock()
	copy(block1, middleBytes)

	if err := bm1.WriteBlock(path1, 0, block1); err != nil {
		t.Fatal(err)
	}

	if err := bm1.Sync(path0); err != nil {
		t.Fatal(err)
	}
	if err := bm1.Sync(path1); err != nil {
		t.Fatal(err)
	}

	// 5. Simuliramo restart novim Block Manager-om.
	bm2, err := blockmanager.NewBlockManager(4096, 10)
	if err != nil {
		t.Fatal(err)
	}

	w2, err := NewWAL(cfg, bm2)
	if err != nil {
		t.Fatalf("recovery failed: %v", err)
	}

	// 6. Mora ostati samo prvi kompletan zapis.
	records, err := w2.ReadRecords()
	if err != nil {
		t.Fatal(err)
	}

	if len(records) != 1 {
		t.Fatalf("expected 1 record, got %d", len(records))
	}

	if string(records[0].Key) != "key1" {
		t.Fatal("first record was corrupted")
	}

	// Drugi segment mora biti obrisan.
	if _, err := os.Stat(path1); !os.IsNotExist(err) {
		t.Fatalf("expected second segment removed, got %v", err)
	}

	if w2.lastSequenceNo != 1 {
		t.Fatalf(
			"expected lastSequenceNo=1, got %d",
			w2.lastSequenceNo,
		)
	}

	// 7. Nastavljamo upis nakon recovery-ja.
	err = w2.Append(&Record{
		Timestamp: 2,
		Key:       []byte("key2"),
		Value:     []byte("value2"),
	})
	if err != nil {
		t.Fatal(err)
	}

	records, err = w2.ReadRecords()
	if err != nil {
		t.Fatal(err)
	}

	if len(records) != 2 {
		t.Fatalf("expected 2 records, got %d", len(records))
	}

	if string(records[1].Key) != "key2" {
		t.Fatal("new record was not appended correctly")
	}
}

func TestRepairIncompleteFirstRecord(t *testing.T) {
	dir := t.TempDir()

	cfg := config.DefaultWALConfig()
	cfg.Directory = dir
	cfg.SegmentSizeBlocks = 1
	cfg.MaxRecordsPerSegment = 10

	bm1, err := blockmanager.NewBlockManager(4096, 10)
	if err != nil {
		t.Fatal(err)
	}

	w1, err := NewWAL(cfg, bm1)
	if err != nil {
		t.Fatal(err)
	}

	// 1. Simuliramo nepotpun prvi zapis.
	first := &Fragment{
		Type:     FragmentFirst,
		RecordID: 1,
		Data:     bytes.Repeat([]byte("A"), 1000),
	}

	firstBytes, err := first.SerializeFragment()
	if err != nil {
		t.Fatal(err)
	}

	path0 := w1.segmentPath(0)

	block0 := bm1.NewEmptyBlock()
	copy(block0, firstBytes)

	if err := bm1.WriteBlock(path0, 0, block0); err != nil {
		t.Fatal(err)
	}

	// 2. Dodajemo MIDDLE fragment u drugi segment.
	path1 := w1.segmentPath(1)

	if err := bm1.CreateFile(path1); err != nil {
		t.Fatal(err)
	}

	middle := &Fragment{
		Type:     FragmentMiddle,
		RecordID: 1,
		Data:     bytes.Repeat([]byte("B"), 1000),
	}

	middleBytes, err := middle.SerializeFragment()
	if err != nil {
		t.Fatal(err)
	}

	block1 := bm1.NewEmptyBlock()
	copy(block1, middleBytes)

	if err := bm1.WriteBlock(path1, 0, block1); err != nil {
		t.Fatal(err)
	}

	if err := bm1.Sync(path0); err != nil {
		t.Fatal(err)
	}

	if err := bm1.Sync(path1); err != nil {
		t.Fatal(err)
	}

	// 3. Restart sa novim Block Manager-om.
	bm2, err := blockmanager.NewBlockManager(4096, 10)
	if err != nil {
		t.Fatal(err)
	}

	w2, err := NewWAL(cfg, bm2)
	if err != nil {
		t.Fatalf("recovery failed: %v", err)
	}

	// 4. WAL mora biti prazan.
	records, err := w2.ReadRecords()
	if err != nil {
		t.Fatal(err)
	}

	if len(records) != 0 {
		t.Fatalf(
			"expected empty WAL, got %d records",
			len(records),
		)
	}

	if w2.lastSequenceNo != 0 {
		t.Fatalf(
			"expected lastSequenceNo=0, got %d",
			w2.lastSequenceNo,
		)
	}

	if w2.currentRecordCount != 0 {
		t.Fatalf(
			"expected record count 0, got %d",
			w2.currentRecordCount,
		)
	}

	// Drugi segment mora biti obrisan.
	if _, err := os.Stat(path1); !os.IsNotExist(err) {
		t.Fatalf(
			"expected second segment removed, got %v",
			err,
		)
	}

	// 5. Novi zapis mora dobiti ID 1.
	err = w2.Append(&Record{
		Timestamp: 1,
		Key:       []byte("new-key"),
		Value:     []byte("new-value"),
	})
	if err != nil {
		t.Fatal(err)
	}

	records, err = w2.ReadRecords()
	if err != nil {
		t.Fatal(err)
	}

	if len(records) != 1 {
		t.Fatalf(
			"expected 1 record, got %d",
			len(records),
		)
	}

	if string(records[0].Key) != "new-key" {
		t.Fatal("new record was not appended correctly")
	}

	if w2.lastSequenceNo != 1 {
		t.Fatalf(
			"expected lastSequenceNo=1, got %d",
			w2.lastSequenceNo,
		)
	}
}

func TestRecoveryDetectsCorruptedFragment(t *testing.T) {
	dir := t.TempDir()

	cfg := config.DefaultWALConfig()
	cfg.Directory = dir

	bm1, err := blockmanager.NewBlockManager(4096, 10)
	if err != nil {
		t.Fatal(err)
	}

	w1, err := NewWAL(cfg, bm1)
	if err != nil {
		t.Fatal(err)
	}

	// 1. Upisujemo ispravan zapis.
	err = w1.Append(&Record{
		Timestamp: 1,
		Key:       []byte("key"),
		Value:     []byte("value"),
	})
	if err != nil {
		t.Fatal(err)
	}

	path := w1.segmentPath(0)

	// 2. Ucitavamo blok i mijenjamo jedan bajt
	// unutar podataka fragmenta.
	block, err := bm1.ReadBlock(path, 0)
	if err != nil {
		t.Fatal(err)
	}

	block[FragmentHeaderSize+5] ^= 0xFF

	if err := bm1.WriteBlock(path, 0, block); err != nil {
		t.Fatal(err)
	}

	if err := bm1.Sync(path); err != nil {
		t.Fatal(err)
	}

	// 3. Restart sa novim Block Manager-om.
	bm2, err := blockmanager.NewBlockManager(4096, 10)
	if err != nil {
		t.Fatal(err)
	}

	// Recovery mora prijaviti gresku.
	_, err = NewWAL(cfg, bm2)
	if err == nil {
		t.Fatal("expected CRC corruption error")
	}

	t.Logf("Recovery correctly detected corruption: %v", err)
}

func TestRecoveryDetectsPartialFragment(t *testing.T) {
	dir := t.TempDir()

	cfg := config.DefaultWALConfig()
	cfg.Directory = dir

	bm1, err := blockmanager.NewBlockManager(4096, 10)
	if err != nil {
		t.Fatal(err)
	}

	w1, err := NewWAL(cfg, bm1)
	if err != nil {
		t.Fatal(err)
	}

	// Pravimo validan fragment.
	fragment := &Fragment{
		Type:     FragmentFull,
		RecordID: 1,
		Data:     bytes.Repeat([]byte("A"), 100),
	}

	serialized, err := fragment.SerializeFragment()
	if err != nil {
		t.Fatal(err)
	}

	// Simuliramo prekid upisa:
	// zapisujemo samo header i prvih 20 bajtova Data.
	partialSize := FragmentHeaderSize + 20

	block := bm1.NewEmptyBlock()
	copy(block, serialized[:partialSize])

	path := w1.segmentPath(0)

	if err := bm1.WriteBlock(path, 0, block); err != nil {
		t.Fatal(err)
	}

	if err := bm1.Sync(path); err != nil {
		t.Fatal(err)
	}

	// Restart sa novim Block Manager-om.
	bm2, err := blockmanager.NewBlockManager(4096, 10)
	if err != nil {
		t.Fatal(err)
	}

	_, err = NewWAL(cfg, bm2)
	if err == nil {
		t.Fatal("expected recovery error for partial fragment")
	}

	t.Logf("Partial fragment correctly detected: %v", err)
}

func TestRecoveryAppendAfterAlmostFullBlock(t *testing.T) {
	dir := t.TempDir()

	cfg := config.DefaultWALConfig()
	cfg.Directory = dir
	cfg.SegmentSizeBlocks = 2
	cfg.MaxRecordsPerSegment = 10

	bm1, err := blockmanager.NewBlockManager(4096, 10)
	if err != nil {
		t.Fatal(err)
	}

	w1, err := NewWAL(cfg, bm1)
	if err != nil {
		t.Fatal(err)
	}

	// Record header = 29 B
	// Fragment header + canary = 21 B
	// Zelimo da ostane 10 B:
	// 4096 - 29 - 21 - 10 = 4036 B vrijednosti.
	value := bytes.Repeat([]byte("A"), 4036)

	err = w1.Append(&Record{
		Timestamp: 1,
		Key:       []byte{},
		Value:     value,
	})
	if err != nil {
		t.Fatal(err)
	}

	if w1.currentBlockIndex != 0 {
		t.Fatalf(
			"expected block 0, got %d",
			w1.currentBlockIndex,
		)
	}

	if w1.currentBlockOffset != 4086 {
		t.Fatalf(
			"expected offset 4086, got %d",
			w1.currentBlockOffset,
		)
	}

	// Restart sa novim Block Manager-om.
	bm2, err := blockmanager.NewBlockManager(4096, 10)
	if err != nil {
		t.Fatal(err)
	}

	w2, err := NewWAL(cfg, bm2)
	if err != nil {
		t.Fatal(err)
	}

	if w2.currentBlockOffset != 4086 {
		t.Fatalf(
			"expected recovered offset 4086, got %d",
			w2.currentBlockOffset,
		)
	}

	// Novi zapis mora preci u sljedeci blok.
	err = w2.Append(&Record{
		Timestamp: 2,
		Key:       []byte("next"),
		Value:     []byte("value"),
	})
	if err != nil {
		t.Fatal(err)
	}

	if w2.currentBlockIndex != 1 {
		t.Fatalf(
			"expected block 1, got %d",
			w2.currentBlockIndex,
		)
	}

	records, err := w2.ReadRecords()
	if err != nil {
		t.Fatal(err)
	}

	if len(records) != 2 {
		t.Fatalf(
			"expected 2 records, got %d",
			len(records),
		)
	}

	if string(records[1].Key) != "next" {
		t.Fatal("second record was not appended correctly")
	}
}

func TestRecoveryRotatesSegmentByRecordCount(t *testing.T) {
    dir := t.TempDir()

    cfg := config.DefaultWALConfig()
    cfg.Directory = dir
    cfg.SegmentSizeBlocks = 2
    cfg.MaxRecordsPerSegment = 2

    bm1, err := blockmanager.NewBlockManager(4096, 10)
    if err != nil {
        t.Fatal(err)
    }

    w1, err := NewWAL(cfg, bm1)
    if err != nil {
        t.Fatal(err)
    }

    // Popunjavamo segment 0 sa dva zapisa.
    for i := 1; i <= 2; i++ {
        err := w1.Append(&Record{
            Timestamp: uint64(i),
            Key:       []byte(fmt.Sprintf("key%d", i)),
            Value:     []byte("value"),
        })
        if err != nil {
            t.Fatal(err)
        }
    }

    if w1.currentSegmentIndex != 0 {
        t.Fatalf(
            "expected segment 0, got %d",
            w1.currentSegmentIndex,
        )
    }

    // Simuliramo restart.
    bm2, err := blockmanager.NewBlockManager(4096, 10)
    if err != nil {
        t.Fatal(err)
    }

    w2, err := NewWAL(cfg, bm2)
    if err != nil {
        t.Fatal(err)
    }

    // Recovery mora rekonstruisati broj zapisa.
    if w2.currentRecordCount != 2 {
        t.Fatalf(
            "expected record count 2, got %d",
            w2.currentRecordCount,
        )
    }

    // Treci zapis mora zapoceti u novom segmentu.
    err = w2.Append(&Record{
        Timestamp: 3,
        Key:       []byte("key3"),
        Value:     []byte("value"),
    })
    if err != nil {
        t.Fatal(err)
    }

    if w2.currentSegmentIndex != 1 {
        t.Fatalf(
            "expected segment 1, got %d",
            w2.currentSegmentIndex,
        )
    }

    if w2.recordCounts[0] != 2 {
        t.Fatalf(
            "expected 2 records in segment 0, got %d",
            w2.recordCounts[0],
        )
    }

    if w2.recordCounts[1] != 1 {
        t.Fatalf(
            "expected 1 record in segment 1, got %d",
            w2.recordCounts[1],
        )
    }

    records, err := w2.ReadRecords()
    if err != nil {
        t.Fatal(err)
    }

    if len(records) != 3 {
        t.Fatalf(
            "expected 3 records, got %d",
            len(records),
        )
    }
}
