package wal

import (
	"bytes"
	"testing"
)

func TestSplitRecordIntoBlocks(t *testing.T) {
	// Simuliramo serijalizovani zapis od 9000 bajtova
	recordData := bytes.Repeat([]byte("A"), 9000)

	blocks, err := SplitRecordIntoBlocks(
		recordData,
		25,
		4096,
		0,
	)
	if err != nil {
		t.Fatal(err)
	}

	if len(blocks) != 3 {
		t.Fatalf(
			"expected 3 blocks, got %d",
			len(blocks),
		)
	}

	expectedTypes := []FragmentType{
		FragmentFirst,
		FragmentMiddle,
		FragmentLast,
	}

	expectedPayloadSizes := []int{
		4075,
		4075,
		850,
	}

	var reconstructed []byte

	for i, block := range blocks {
		fragment, err := DeserializeFragment(block)
		if err != nil {
			t.Fatal(err)
		}

		if fragment.Type != expectedTypes[i] {
			t.Errorf("unexpected fragment type in block %d", i)
		}

		if len(fragment.Data) != expectedPayloadSizes[i] {
			t.Errorf("unexpected payload size in block %d", i)
		}

		reconstructed = append(reconstructed, fragment.Data...)
	}

	if !bytes.Equal(reconstructed, recordData) {
		t.Fatal("reconstructed data does not match original")
	}
}
