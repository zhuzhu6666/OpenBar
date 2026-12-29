//go:build !windows

package market

import "os"

func loadSecret() (uint64, []byte, error) { return 0, nil, os.ErrNotExist }
