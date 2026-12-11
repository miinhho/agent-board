// The Linux OpenSandbox harness owns one disposable Docker fixture and runs
// the chart deployment and live scenarios as a child.
package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"net/netip"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strconv"
	"syscall"
	"time"

	"github.com/containerd/errdefs"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/network"
	"github.com/moby/moby/client"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/k3s"
	"go.yaml.in/yaml/v3"
)

const ownerLabel = "agent-board.opensandbox-test"

var (
	apiPort  = network.MustParsePort("6443/tcp")
	loopback = netip.MustParseAddr("127.0.0.1")
)

type fixture struct {
	cli      *testcontainers.DockerClient
	run      string
	scratch  string
	bridgeID string
	node     *k3s.K3sContainer
	guest    string
	api      string
	volumes  map[string]struct{}
}

func main() {
	mounted := len(os.Args) > 1 && os.Args[1] == "--mounted-reader"
	if len(os.Args) != 4 && !mounted {
		fmt.Fprintln(os.Stderr, "usage: opensandbox-owner SCRATCH SCRIPT CHARTS")
		os.Exit(2)
	}
	signals := make(chan os.Signal, 1)
	signal.Notify(signals, syscall.SIGHUP, os.Interrupt, syscall.SIGTERM)
	ctx, cancel := context.WithCancelCause(context.Background())
	go func() {
		sig := <-signals
		cancel(interrupted{sig.(syscall.Signal)})
	}()

	var status int
	if mounted {
		status = runMountedReader(ctx, os.Args[2:])
	} else {
		status = run(ctx, os.Args[1], os.Args[2], os.Args[3])
	}
	var stop interrupted
	if errors.As(context.Cause(ctx), &stop) {
		status = 128 + int(stop.Signal)
	}
	os.Exit(status)
}

type interrupted struct{ syscall.Signal }

func (s interrupted) Error() string { return s.String() }

func run(ctx context.Context, scratch, script, charts string) (status int) {
	var nonce [12]byte
	rand.Read(nonce[:])
	f := fixture{
		run:     "ab-open-" + hex.EncodeToString(nonce[:]),
		scratch: scratch,
		volumes: make(map[string]struct{}),
	}
	defer func() {
		if err := f.cleanup(); err != nil {
			fmt.Fprintf(os.Stderr, "OpenSandbox cleanup (%s): %v\n", f.run, err)
			if status == 0 {
				status = 1
			}
		}
	}()

	if err := f.startAndDeploy(ctx, script, charts); err != nil {
		fmt.Fprintf(os.Stderr, "OpenSandbox (%s): %v\n", f.run, err)
		var exit *exec.ExitError
		if errors.As(err, &exit) && exit.ExitCode() > 0 {
			return exit.ExitCode()
		}
		return 1
	}
	return 0
}

func (f *fixture) startAndDeploy(ctx context.Context, script, charts string) error {
	startup, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	if err := f.openDocker(startup); err != nil {
		return err
	}
	guest := "agent-board-opensandbox-waitpoint:" + f.run
	if _, err := f.cli.ImageInspect(startup, guest); !errdefs.IsNotFound(err) {
		if err == nil {
			return fmt.Errorf("refusing to replace existing guest tag %s", guest)
		}
		return fmt.Errorf("inspect guest tag: %w", err)
	}
	f.guest = guest
	gateway, err := f.startNode(startup, "rancher/k3s:v1.34.3-k3s1")
	if err != nil {
		return err
	}
	fmt.Printf("OpenSandbox fixture: run=%s bridge=%s gateway=%s node=%s api=%s guest=%s\n", f.run, f.bridgeID, gateway, f.node.GetContainerID(), f.api, f.guest)
	cmd := exec.CommandContext(ctx, "bash", script, "--deploy", charts)
	cmd.Cancel = func() error { return cmd.Process.Signal(syscall.SIGTERM) }
	cmd.Env = append(os.Environ(),
		"OPEN_SANDBOX_SCRATCH="+f.scratch,
		"OPEN_SANDBOX_RUN="+f.run,
		"OPEN_SANDBOX_CONTROL="+gateway.String(),
		"OPEN_SANDBOX_NODE_ID="+f.node.GetContainerID(),
		"OPEN_SANDBOX_GUEST="+f.guest,
	)
	cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
	return cmd.Run()
}

func (f *fixture) openDocker(ctx context.Context) error {
	// The owner reconciles its own resources; do not start Ryuk.
	if err := os.Setenv("TESTCONTAINERS_RYUK_DISABLED", "true"); err != nil {
		return err
	}
	cli, err := testcontainers.NewDockerClientWithOpts(ctx)
	if err != nil {
		return fmt.Errorf("connect to Docker: %w", err)
	}
	f.cli = cli
	return nil
}

func (f *fixture) startNode(startup context.Context, nodeImage string, args ...string) (netip.Addr, error) {
	labels := map[string]string{ownerLabel: f.run}
	bridge, err := f.cli.NetworkCreate(startup, f.run, client.NetworkCreateOptions{Driver: "bridge", Labels: labels})
	if err != nil {
		return netip.Addr{}, err
	}
	f.bridgeID = bridge.ID
	bridgeInfo, err := f.cli.NetworkInspect(startup, bridge.ID, client.NetworkInspectOptions{})
	if err != nil {
		return netip.Addr{}, err
	}
	if bridgeInfo.Network.ID != bridge.ID || bridgeInfo.Network.Driver != "bridge" || bridgeInfo.Network.Labels[ownerLabel] != f.run {
		return netip.Addr{}, fmt.Errorf("network %s is not the owned bridge", bridge.ID)
	}
	var gateway netip.Addr
	for _, cfg := range bridgeInfo.Network.IPAM.Config {
		if addr := cfg.Gateway; addr.Is4() && addr.IsGlobalUnicast() {
			if gateway.IsValid() {
				return netip.Addr{}, fmt.Errorf("bridge %s has multiple IPv4 gateways", bridge.ID)
			}
			gateway = addr
		}
	}
	if !gateway.IsValid() {
		return netip.Addr{}, fmt.Errorf("bridge %s has no usable IPv4 gateway", bridge.ID)
	}

	f.node, err = k3s.Run(startup, nodeImage,
		testcontainers.WithName(f.run),
		testcontainers.WithLabels(labels),
		testcontainers.WithImagePlatform("linux/amd64"),
		testcontainers.WithEnv(map[string]string{"K3S_KUBECONFIG_MODE": "600"}),
		testcontainers.WithCmd(append([]string{"server", "--disable=traefik,servicelb,metrics-server", "--tls-san=127.0.0.1"}, args...)...),
		testcontainers.CustomizeRequestOption(func(req *testcontainers.GenericContainerRequest) error {
			req.Networks = []string{bridge.ID}
			// The module exposes both 6443 and 8443 by default. Adding a port
			// would leave the second one implicitly published by the provider.
			req.ExposedPorts = []string{"6443/tcp"}
			return nil
		}),
		testcontainers.WithHostConfigModifier(func(config *container.HostConfig) {
			config.NetworkMode = container.NetworkMode(bridge.ID)
			config.PortBindings = network.PortMap{apiPort: {{HostIP: loopback, HostPort: "0"}}}
		}),
	)
	if err != nil {
		return netip.Addr{}, err
	}
	nodeID := f.node.GetContainerID()
	info, err := f.node.Inspect(startup)
	if err != nil {
		return netip.Addr{}, fmt.Errorf("inspect K3s node %s: %w", nodeID, err)
	}
	f.recordVolumes(info.Mounts)
	settings := info.NetworkSettings
	if settings == nil {
		return netip.Addr{}, fmt.Errorf("K3s node %s has no network settings", nodeID)
	}
	if err := verifyNodeBridge(settings.Networks, bridge.ID); err != nil {
		return netip.Addr{}, fmt.Errorf("inspect K3s node %s: %w", nodeID, err)
	}
	ports := settings.Ports[apiPort]
	if len(settings.Ports) != 1 || len(ports) != 1 || ports[0].HostIP != loopback {
		return netip.Addr{}, fmt.Errorf("K3s node %s must publish only 6443/tcp on IPv4 loopback: %v", nodeID, ports)
	}
	port, err := strconv.ParseUint(ports[0].HostPort, 10, 16)
	if err != nil || port == 0 {
		return netip.Addr{}, fmt.Errorf("K3s node %s has invalid API port %q", nodeID, ports[0].HostPort)
	}
	f.api = netip.AddrPortFrom(loopback, uint16(port)).String()
	if err := f.writeKubeConfig(startup); err != nil {
		return netip.Addr{}, err
	}
	return gateway, nil
}

func verifyNodeBridge(networks map[string]*network.EndpointSettings, bridgeID string) error {
	if len(networks) != 1 {
		return fmt.Errorf("expected exactly one attachment to owned bridge %s, found %d", bridgeID, len(networks))
	}
	for key, endpoint := range networks {
		if endpoint == nil {
			return fmt.Errorf("attachment %q has no endpoint for owned bridge %s", key, bridgeID)
		}
		if endpoint.NetworkID != bridgeID {
			return fmt.Errorf("attachment %q identifies network %q, not owned bridge %s", key, endpoint.NetworkID, bridgeID)
		}
	}
	return nil
}

func (f *fixture) writeKubeConfig(ctx context.Context) error {
	// The module's GetKubeConfig selects the Docker daemon's host. Use the
	// generated credentials directly with the address confirmed by inspection.
	reader, err := f.node.CopyFileFromContainer(ctx, "/etc/rancher/k3s/k3s.yaml")
	if err != nil {
		return fmt.Errorf("copy K3s kubeconfig: %w", err)
	}
	defer func() { _ = reader.Close() }()
	var config k3s.KubeConfigValue
	if err := yaml.NewDecoder(reader).Decode(&config); err != nil {
		return fmt.Errorf("decode K3s kubeconfig: %w", err)
	}
	if len(config.Clusters) != 1 || config.Clusters[0].Cluster.CertificateAuthorityData == "" ||
		len(config.Users) != 1 || config.Users[0].User.ClientCertificateData == "" || config.Users[0].User.ClientKeyData == "" {
		return errors.New("expected a K3s kubeconfig with one cluster, an embedded CA, and client credentials")
	}
	config.Clusters[0].Cluster.Server = "https://" + f.api
	contents, err := yaml.Marshal(&config)
	if err != nil {
		return fmt.Errorf("encode K3s kubeconfig: %w", err)
	}
	if err := os.WriteFile(filepath.Join(f.scratch, "kubeconfig"), contents, 0600); err != nil {
		return fmt.Errorf("write K3s kubeconfig: %w", err)
	}
	return nil
}
