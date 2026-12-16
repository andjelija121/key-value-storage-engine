package wal

import (
	"bytes"
	"testing"
)

func TestReadFragmentsFromBlock(t *testing.T) {
	block := make([]byte, 4096)

	first := &Fragment{
		Type:     FragmentFull,
		RecordID: 1,
		Length:   3,
		Data:     []byte("Ana"),
	}

	second := &Fragment{
		Type:     FragmentFull,
		RecordID: 2,
		Length:   4,
		Data:     []byte("Test"),
	}

	firstBytes, err := first.SerializeFragment()
	if err != nil {
		t.Fatal(err)
	}

	secondBytes, err := second.SerializeFragment()
	if err != nil {
		t.Fatal(err)
	}

	offset := 0

	copy(block[offset:], firstBytes)
	offset += len(firstBytes)

	copy(block[offset:], secondBytes)

	fragments, err := ReadFragmentsFromBlock(block)
	if err != nil {
		t.Fatal(err)
	}

	if len(fragments) != 2 {
		t.Fatalf(
			"expected 2 fragments, got %d",
			len(fragments),
		)
	}

	if fragments[0].RecordID != 1 {
		t.Fatal("wrong first fragment RecordID")
	}

	if fragments[1].RecordID != 2 {
		t.Fatal("wrong second fragment RecordID")
	}
}

func TestRecordAssembler(t *testing.T) {
	assembler := &RecordAssembler{}

	fragments := []*Fragment{
		{
			Type:     FragmentFirst,
			RecordID: 5,
			Data:     []byte("Hel"),
		},
		{
			Type:     FragmentMiddle,
			RecordID: 5,
			Data:     []byte("lo "),
		},
		{
			Type:     FragmentLast,
			RecordID: 5,
			Data:     []byte("Ana"),
		},
	}

	for i, fragment := range fragments {
		data, complete, err := assembler.AddFragment(fragment)
		if err != nil {
			t.Fatal(err)
		}

		if i < 2 && complete {
			t.Fatal("record completed too early")
		}

		if i == 2 {
			if !complete {
				t.Fatal("record should be complete")
			}

			if string(data) != "Hello Ana" {
				t.Fatalf("unexpected data: %s", data)
			}
		}
	}
}

/*
1. Kreira WAL.
2. Upiše nekoliko zapisa pomoću Append().
3. Pročita ih pomoću ReadRecords().
4. Provjeri da li su pročitani podaci jednaki originalnim
*/
func TestReadRecords(t *testing.T) {
	w := newTestWAL(t, 2, 10)

	original := []*Record{
		{
			Timestamp: 100,
			Key:       []byte("ime"),
			Value:     []byte("Ana"),
		},
		{
			Timestamp: 200,
			Key:       []byte("grad"),
			Value:     []byte("Novi Sad"),
		},
		{
			Timestamp: 300,
			Key:       []byte("large"),
			Value:     bytes.Repeat([]byte("A"), 10000),
		},
	}

	for _, record := range original {
		if err := w.Append(record); err != nil {
			t.Fatalf("append failed: %v", err)
		}
	}

	recovered, err := w.ReadRecords()
	if err != nil {
		t.Fatalf("read records failed: %v", err)
	}

	if len(recovered) != len(original) {
		t.Fatalf(
			"expected %d records, got %d",
			len(original), len(recovered),
		)
	}

	for i := range original {
		if !bytes.Equal(original[i].Key, recovered[i].Key) {
			t.Fatalf("wrong key at index %d", i)
		}

		if !bytes.Equal(original[i].Value, recovered[i].Value) {
			t.Fatalf("wrong value at index %d", i)
		}

		if original[i].Timestamp != recovered[i].Timestamp {
			t.Fatalf("wrong timestamp at index %d", i)
		}
	}
}
