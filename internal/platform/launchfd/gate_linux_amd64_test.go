package launchfd

import (
	"os/exec"
	"testing"

	"golang.org/x/sys/unix"
)

func TestPopulatedRequiresOneKernelWitness(t *testing.T) {
	for _, tc := range []struct {
		text        string
		empty, pass bool
	}{
		{"frozen 0\npopulated 0\n", true, true},
		{"populated 1\nfrozen 0\n", false, true},
		{"frozen 0\n", false, false},
		{"populated 0\npopulated 1\n", false, false},
		{"populated 0 extra\n", false, false},
	} {
		got, err := parsePopulated([]byte(tc.text))
		if got != tc.empty || (err == nil) != tc.pass {
			t.Fatalf("unexpected witness result for %q: %t, %v", tc.text, got, err)
		}
	}
}

func TestPIDAliveRejectsReapedChild(t *testing.T) {
	child := exec.Command("/bin/sh", "-c", "read stop")
	in, err := child.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := child.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = in.Close(); _ = child.Wait() }()
	fd, err := unix.PidfdOpen(child.Process.Pid, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer closeFD(fd)
	if !PIDAlive(fd) {
		t.Fatal("blocked child did not register as live")
	}
	if err := in.Close(); err != nil {
		t.Fatal(err)
	}
	_ = child.Wait()
	if PIDAlive(fd) {
		t.Fatal("reaped child still registered as live")
	}
}
