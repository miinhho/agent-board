package secretinput

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strings"
	"syscall"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

const (
	testPrompt = "Enter test credential: "
	testCanary = "not-a-real-credential_CANARY"
)

func TestProtectedInputPTY(t *testing.T) {
	for _, tc := range []struct {
		name   string
		input  string
		cancel bool
	}{
		{name: "large paste", input: testLargePaste() + "\n"},
		{name: "editing", input: testCanary + "X\x7fY\b\r"},
		{name: "overflow", input: testCanary + strings.Repeat("x", 4096) + "\n"},
		{name: "interrupt", input: testCanary + "\x03"},
		{name: "terminal EOF", input: testCanary + "\x04"},
		{name: "cancel", input: testCanary, cancel: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			master, slave, original := openTestPTY(t)
			cmd := testChild(t, tc.name)
			cmd.ExtraFiles = []*os.File{slave}
			cmd.SysProcAttr.Setctty, cmd.SysProcAttr.Ctty = true, 3
			cmd.WaitDelay = time.Second
			var control io.WriteCloser
			if tc.cancel {
				var err error
				control, err = cmd.StdinPipe()
				if err != nil {
					t.Fatal(err)
				}
				defer control.Close()
			} else {
				cmd.Stdin = strings.NewReader("not the credential\n")
			}
			var diagnostics bytes.Buffer
			cmd.Stdout, cmd.Stderr = &diagnostics, &diagnostics
			if err := cmd.Start(); err != nil {
				t.Fatal(err)
			}
			defer func() {
				_ = cmd.Process.Kill()
				_ = cmd.Wait()
			}()
			prompt := make([]byte, len(testPrompt))
			if _, err := io.ReadFull(master, prompt); err != nil || string(prompt) != testPrompt {
				t.Fatalf("controlling terminal did not receive prompt: %v", err)
			}
			if _, err := io.WriteString(master, tc.input); err != nil {
				t.Fatalf("write terminal input: %v", err)
			}
			if tc.cancel {
				if err := control.Close(); err != nil {
					t.Fatal(err)
				}
			}
			err := cmd.Wait()
			if bytes.Contains(diagnostics.Bytes(), []byte(testCanary)) {
				t.Fatal("credential canary appeared in process output")
			}
			if err != nil || diagnostics.Len() != 0 {
				t.Fatalf("child failed or wrote outside the terminal (exit: %v, output bytes: %d)", err, diagnostics.Len())
			}
			restored, err := unix.IoctlGetTermios(int(slave.Fd()), unix.TCGETS)
			if err != nil || *original != *restored {
				t.Fatalf("original terminal settings not restored: %v", err)
			}
			if !tc.cancel {
				var end [2]byte
				if _, err := io.ReadFull(master, end[:]); err != nil || string(end[:]) != "\r\n" {
					t.Fatalf("prompt did not finish on its own line: %v", err)
				}
			}
			// Only the prompt and its line break may reach the terminal.
			fds := []unix.PollFd{{Fd: int32(master.Fd()), Events: unix.POLLIN}}
			if n, err := unix.Poll(fds, 0); n != 0 || err != nil {
				t.Fatalf("unexpected terminal output after prompt: %v", err)
			}
		})
	}
}

func TestProtectedInputRejectsPipedStdin(t *testing.T) {
	cmd := testChild(t, "no tty")
	cmd.Stdin = strings.NewReader(testCanary + "\n")
	if output, err := cmd.CombinedOutput(); err != nil || len(output) != 0 {
		t.Fatalf("child did not reject piped stdin silently (exit: %v, output bytes: %d)", err, len(output))
	}
}

func testChild(t *testing.T, mode string) *exec.Cmd {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	t.Cleanup(cancel)
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestProtectedInputChild$")
	cmd.Env = append(os.Environ(), "SECRETINPUT_TEST_CHILD="+mode)
	cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
	return cmd
}

func openTestPTY(t *testing.T) (*os.File, *os.File, *unix.Termios) {
	t.Helper()
	master, err := os.OpenFile("/dev/ptmx", os.O_RDWR|unix.O_NOCTTY|unix.O_NONBLOCK, 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = master.Close() })
	if err := master.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatal(err)
	}
	fd := int(master.Fd())
	if err := unix.IoctlSetPointerInt(fd, unix.TIOCSPTLCK, 0); err != nil {
		t.Fatal(err)
	}
	number, err := unix.IoctlGetInt(fd, unix.TIOCGPTN)
	if err != nil {
		t.Fatal(err)
	}
	slave, err := os.OpenFile(fmt.Sprintf("/dev/pts/%d", number), os.O_RDWR|unix.O_NOCTTY, 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = slave.Close() })
	original, err := unix.IoctlGetTermios(int(slave.Fd()), unix.TCGETS)
	if err != nil {
		t.Fatal(err)
	}
	original.Lflag |= unix.ECHO | unix.ECHONL | unix.ICANON | unix.ISIG
	original.Oflag |= unix.OPOST | unix.ONLCR
	if err := unix.IoctlSetTermios(int(slave.Fd()), unix.TCSETS, original); err != nil {
		t.Fatal(err)
	}
	return master, slave, original
}

func testLargePaste() string {
	return base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{'Z'}, 64<<10))
}

func TestProtectedInputChild(t *testing.T) {
	mode := os.Getenv("SECRETINPUT_TEST_CHILD")
	if mode == "" {
		return
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	limit := len(testCanary) + 1
	var want string
	var wantErr error
	switch mode {
	case "large paste":
		want = testLargePaste()
		limit = len(want)
	case "editing":
		want = testCanary
	case "overflow":
		wantErr = ErrTooLong
	case "interrupt", "terminal EOF":
		wantErr = ErrAborted
	case "cancel":
		wantErr = context.Canceled
		go func() {
			_, _ = io.Copy(io.Discard, os.Stdin)
			cancel()
		}()
	case "no tty":
		wantErr = ErrUnavailable
	default:
		os.Exit(2)
	}
	got, err := Read(ctx, testPrompt, limit)
	if !errors.Is(err, wantErr) || (wantErr != nil && got != nil) || !bytes.Equal(got, []byte(want)) {
		os.Exit(1)
	}
	clear(got)
	os.Exit(0)
}
