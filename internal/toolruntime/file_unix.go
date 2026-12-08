//go:build unix

package toolruntime

import "syscall"

// A FIFO swapped in after Stat must not block open waiting for a writer.
const regularOpenFlags = syscall.O_NONBLOCK | syscall.O_NOCTTY
