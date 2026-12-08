//go:build windows

package blockmanager

import "os"

func syncFile(file *os.File) error {
	return file.Sync() //Na Windowsu file.Sync() koristi odgovarajući Windows API, odnosno mehanizam zasnovan na FlushFileBuffers.
}
