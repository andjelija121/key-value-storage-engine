//go:build linux

package blockmanager

import (
    "os"

    "golang.org/x/sys/unix"
)

func syncFile(file *os.File) error {
    return unix.Fdatasync(int(file.Fd()))
}
//file.Fd() vraća deskriptor otvorenog fajla.