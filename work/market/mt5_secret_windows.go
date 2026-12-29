package market

import (
	"encoding/binary"
	"golang.org/x/sys/windows"
	"os"
	"path/filepath"
	"unsafe"
)

func secretPath() string {
	return filepath.Join(os.Getenv("LOCALAPPDATA"), "OpenBar", "Bybit-Live-2.dpapi")
}
func unprotectMT5(data []byte) ([]byte, error) {
	if len(data) == 0 {
		return nil, os.ErrInvalid
	}
	in := windows.DataBlob{Size: uint32(len(data)), Data: &data[0]}
	var out windows.DataBlob
	err := windows.CryptUnprotectData(&in, nil, nil, 0, nil, 1, &out)
	if err != nil {
		return nil, err
	}
	defer windows.LocalFree(windows.Handle(unsafe.Pointer(out.Data)))
	b := unsafe.Slice(out.Data, out.Size)
	defer clear(b)
	return append([]byte(nil), b...), nil
}
func loadSecret() (uint64, []byte, error) {
	b, e := os.ReadFile(secretPath())
	if e != nil {
		return 0, nil, e
	}
	raw, e := unprotectMT5(b)
	if e != nil || len(raw) <= 8 {
		return 0, nil, os.ErrInvalid
	}
	return binary.LittleEndian.Uint64(raw), raw[8:], nil
}
