package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"
	"time"

	"github.com/containerd/errdefs"
)

const mountedNode = "rancher/k3s@sha256:c63773f3549c09ac5f79f57ae3b057118e7de394b3ae84cd9faf68a1be872ae5"

func runMountedReader(ctx context.Context, args []string) int {
	if err := runMounted(ctx, args); err != nil {
		fmt.Fprintf(os.Stderr, "mounted runtime fixture: %v\n", err)
		return 1
	}
	return 0
}

func runMounted(ctx context.Context, args []string) (result error) {
	if runtime.GOOS != "linux" || runtime.GOARCH != "amd64" || os.Geteuid() == 0 || os.Getenv("AB_MOUNTED_RUNTIME_APPROVED") != "1" || len(args) != 5 {
		return errors.New("requires a dedicated approved Linux runner: RUNNER_ROOT PROBE SCENARIO KUBECTL DOCKER")
	}
	kernel, err := os.ReadFile("/proc/sys/kernel/osrelease")
	if err != nil || strings.Contains(strings.ToLower(string(kernel)), "microsoft") {
		return errors.New("requires a native Linux kernel")
	}
	for _, path := range args {
		if !filepath.IsAbs(path) || filepath.Clean(path) != path {
			return errors.New("requires literal absolute runner and tool paths")
		}
	}
	root := args[0]
	// A protected outer gate must have created this otherwise-unused daemon.
	// Refusing even to dial a default socket is part of the fixture boundary.
	socket := filepath.Join(root, "daemon.sock")
	st, err := os.Lstat(socket)
	if err != nil || st.Mode()&os.ModeSocket == 0 || root == "/" || root == "/run" || root == "/var/run" {
		return errors.New("missing dedicated runner socket")
	}
	scratch, err := os.MkdirTemp(root, "mounted-reader-")
	if err != nil {
		return err
	}
	var nonce [12]byte
	rand.Read(nonce[:])
	f := fixture{run: "ab-mounted-" + hex.EncodeToString(nonce[:]), scratch: scratch, volumes: make(map[string]struct{})}
	defer func() {
		if err := f.cleanup(); err != nil {
			fmt.Fprintln(os.Stderr, "mounted runtime ownership teardown failed")
			result = errors.Join(result, err)
		}
	}()
	for _, key := range []string{"DOCKER_CONTEXT", "DOCKER_TLS_VERIFY", "DOCKER_CERT_PATH", "TESTCONTAINERS_DOCKER_SOCKET_OVERRIDE", "TESTCONTAINERS_HOST_OVERRIDE", "KUBECONFIG"} {
		if err := os.Unsetenv(key); err != nil {
			return err
		}
	}
	dockerConfig := filepath.Join(scratch, "docker")
	if err := os.Mkdir(dockerConfig, 0700); err != nil {
		return err
	}
	for key, value := range map[string]string{"DOCKER_HOST": "unix://" + socket, "DOCKER_CONFIG": dockerConfig, "HOME": scratch} {
		if err := os.Setenv(key, value); err != nil {
			return err
		}
	}
	startup, stop := context.WithTimeout(ctx, 2*time.Minute)
	defer stop()
	info, err := exec.CommandContext(startup, args[4], "info", "--format", "{{.DockerRootDir}} {{.OSType}} {{.Architecture}} {{json .SecurityOptions}} {{.ServerVersion}}").Output()
	if err != nil {
		return errors.New("cannot inspect dedicated daemon")
	}
	fields := strings.Fields(string(info))
	if len(fields) != 5 || fields[0] != filepath.Join(root, "docker-data") || fields[1] != "linux" ||
		fields[2] != "x86_64" && fields[2] != "amd64" || strings.Contains(fields[3], "rootless") || strings.Contains(fields[3], "userns") {
		return errors.New("unexpected local daemon profile")
	}
	fmt.Printf("mounted runner kernel=%s daemon=%s policy=%s\n", strings.TrimSpace(string(kernel)), fields[4], fields[3])
	if err := f.openDocker(startup); err != nil {
		return err
	}
	if f.cli.DaemonHost() != "unix://"+socket {
		return errors.New("owner connected to an unexpected daemon")
	}
	guest := "docker.io/library/" + f.run + ":fixture"
	if _, err := f.cli.ImageInspect(startup, guest); !errdefs.IsNotFound(err) {
		return errors.New("run-owned image tag is unavailable")
	}
	f.guest = guest
	if _, err := f.startNode(startup, mountedNode, "--disable=coredns,local-storage", "--disable-network-policy", "--disable-helm-controller", "--pause-image=docker.io/rancher/mirrored-pause:3.6"); err != nil {
		return err
	}
	stop()
	stage, cancel := context.WithTimeout(ctx, 3*time.Minute)
	defer cancel()
	cmd := exec.CommandContext(stage, "/bin/bash", args[2], scratch, f.run, f.node.GetContainerID(), guest, root, args[1], args[3], args[4])
	cmd.Cancel = func() error { return cmd.Process.Signal(syscall.SIGTERM) }
	cmd.WaitDelay = 55 * time.Second
	cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
	return cmd.Run()
}
