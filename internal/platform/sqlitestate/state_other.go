//go:build !windows && !linux && !darwin && !dragonfly && !freebsd && !netbsd && !openbsd

package sqlitestate

import "io"

func hold(string) (io.Closer, error) { return nil, errState }
