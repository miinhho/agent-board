package secretinput

import (
	"context"
	"errors"
	"fmt"
	"io"

	"golang.org/x/sys/unix"
)

// Read prompts on the foreground controlling terminal and reads one line without
// echo. limit is the maximum number of bytes, excluding the line terminator.
// The caller owns the returned bytes and should clear them after use.
func Read(ctx context.Context, prompt string, limit int) (secret []byte, err error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if limit <= 0 {
		return nil, errors.New("protected input requires a positive byte limit")
	}
	fd, err := unix.Open("/dev/tty", unix.O_RDWR|unix.O_NOCTTY|unix.O_CLOEXEC|unix.O_NONBLOCK, 0)
	if err != nil {
		return nil, ErrUnavailable
	}
	defer unix.Close(fd)
	foreground, err := unix.IoctlGetInt(fd, unix.TIOCGPGRP)
	if err != nil || foreground != unix.Getpgrp() {
		return nil, ErrUnavailable
	}
	original, err := unix.IoctlGetTermios(fd, unix.TCGETS)
	if err != nil {
		return nil, fmt.Errorf("read terminal settings: %w", err)
	}
	protected := *original
	// Noncanonical mode avoids Linux's 4096-byte canonical line buffer.
	// Handle control bytes ourselves so they cannot echo or generate signals.
	protected.Iflag = 0
	protected.Lflag &^= unix.ICANON | unix.ISIG | unix.IEXTEN | unix.ECHO | unix.ECHONL
	protected.Cc[unix.VMIN], protected.Cc[unix.VTIME] = 1, 0
	if err := setTermios(fd, &protected); err != nil {
		return nil, fmt.Errorf("disable terminal echo: %w", err)
	}
	defer func() {
		if restoreErr := setTermios(fd, original); restoreErr != nil {
			clear(secret)
			secret = nil
			err = errors.Join(err, fmt.Errorf("restore terminal settings: %w", restoreErr))
		}
	}()
	if err := writePrompt(ctx, fd, prompt); err != nil {
		return nil, fmt.Errorf("write protected input prompt: %w", err)
	}
	line, err := readLine(ctx, fd, limit)
	if ctx.Err() == nil {
		if endErr := writePrompt(ctx, fd, "\n"); endErr != nil {
			clear(line)
			return nil, errors.Join(err, fmt.Errorf("finish protected input prompt: %w", endErr))
		}
	}
	return line, err
}

func setTermios(fd int, settings *unix.Termios) error {
	for {
		// Flush unread input before changing modes, especially before echo returns.
		if err := unix.IoctlSetTermios(fd, unix.TCSETSF, settings); err != unix.EINTR {
			return err
		}
	}
}

func waitReady(ctx context.Context, fd int, event int16) error {
	fds := []unix.PollFd{{Fd: int32(fd), Events: event}}
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		// A short poll timeout bounds cancellation latency without a goroutine.
		_, err := unix.Poll(fds, 50)
		if err == unix.EINTR {
			continue
		}
		if err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		switch ready := fds[0].Revents; {
		case ready&event != 0:
			return nil
		case ready&unix.POLLHUP != 0:
			return io.EOF
		case ready&(unix.POLLERR|unix.POLLNVAL) != 0:
			return unix.EIO
		}
	}
}

func writePrompt(ctx context.Context, fd int, prompt string) error {
	for pending := []byte(prompt); len(pending) > 0; {
		if err := waitReady(ctx, fd, unix.POLLOUT); err != nil {
			return err
		}
		n, err := unix.Write(fd, pending)
		if err == unix.EINTR || err == unix.EAGAIN {
			continue
		}
		if err != nil {
			return err
		}
		pending = pending[n:]
	}
	return nil
}

func readLine(ctx context.Context, fd, limit int) ([]byte, error) {
	line := make([]byte, 0, limit)
	var chunk [4096]byte
	var accepted, tooLong bool
	defer func() {
		clear(chunk[:])
		if !accepted {
			clear(line)
		}
	}()
	for {
		if err := waitReady(ctx, fd, unix.POLLIN); err != nil {
			return nil, err
		}
		n, err := unix.Read(fd, chunk[:])
		if err == unix.EINTR || err == unix.EAGAIN {
			continue
		}
		if err != nil {
			return nil, err
		}
		if n == 0 {
			return nil, io.EOF
		}
		for _, b := range chunk[:n] {
			switch b {
			case '\n', '\r':
				if tooLong {
					return nil, ErrTooLong
				}
				accepted = true
				return line, nil
			case 3, 4: // Ctrl-C, Ctrl-D
				return nil, ErrAborted
			case '\b', 127:
				if len(line) > 0 && !tooLong {
					line[len(line)-1] = 0
					line = line[:len(line)-1]
				}
			default:
				if len(line) == limit {
					// Drain the rest of the paste before restoring echo.
					tooLong = true
				} else {
					line = append(line, b)
				}
			}
		}
	}
}
