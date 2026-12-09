package main

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"time"

	"github.com/containerd/errdefs"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/mount"
	"github.com/moby/moby/client"
	"github.com/testcontainers/testcontainers-go"
)

func (f *fixture) recordVolumes(mounts []container.MountPoint) {
	// K3s declares Dockerfile volumes. The node uses no named or bound data
	// mounts, so these volume names were allocated only for this container.
	for _, attached := range mounts {
		if attached.Type == mount.TypeVolume {
			f.volumes[attached.Name] = struct{}{}
		}
	}
}

func (f *fixture) cleanup() error {
	var errs []error
	record := func(err error, action string) {
		if err != nil && !errdefs.IsNotFound(err) {
			errs = append(errs, fmt.Errorf("%s: %w", action, err))
		}
	}
	forwards, err := os.ReadFile(filepath.Join(f.scratch, "forward-addresses"))
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		errs = append(errs, fmt.Errorf("read forward addresses: %w", err))
	}
	listeners := strings.Fields(string(forwards))
	for _, address := range listeners {
		errs = append(errs, closedListener(address))
	}

	if f.cli != nil {
		defer func() { _ = f.cli.Close() }()
		ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
		defer cancel()
		filters := make(client.Filters).Add("label", ownerLabel+"="+f.run)
		containers := client.ContainerListOptions{All: true, Filters: filters}
		networks := client.NetworkListOptions{Filters: filters}
		images := client.ImageListOptions{All: true, Filters: filters}

		// Reconcile the owned IDs even if Docker created a resource before
		// startup returned a handle. Bash and its own children are reaped now.
		nodes, err := f.cli.ContainerList(ctx, containers)
		record(err, "find owned nodes")
		var nodeID string
		nodeIDs := make([]string, 0, len(nodes.Items)+1)
		if f.node != nil {
			nodeID = f.node.GetContainerID()
			nodeIDs = append(nodeIDs, nodeID)
			info, err := f.node.Inspect(ctx)
			record(err, "inspect K3s mounts")
			if err == nil {
				f.recordVolumes(info.Mounts)
			}
			err = f.node.Terminate(ctx, testcontainers.StopTimeout(5*time.Second))
			record(err, "terminate K3s node "+nodeID)
			if err != nil && !errdefs.IsNotFound(err) {
				_, err := f.cli.ContainerRemove(ctx, nodeID, client.ContainerRemoveOptions{Force: true, RemoveVolumes: true})
				record(err, "force-remove K3s node "+nodeID)
			}
		}
		for _, node := range nodes.Items {
			if node.ID != nodeID {
				nodeIDs = append(nodeIDs, node.ID)
				f.recordVolumes(node.Mounts)
				_, err := f.cli.ContainerRemove(ctx, node.ID, client.ContainerRemoveOptions{Force: true, RemoveVolumes: true})
				record(err, "remove partially created K3s node "+node.ID)
			}
		}
		volumes := slices.Sorted(maps.Keys(f.volumes))
		for _, volume := range volumes {
			// Normally terminate with RemoveVolumes has already removed it.
			_, err := f.cli.VolumeRemove(ctx, volume, client.VolumeRemoveOptions{})
			record(err, "remove anonymous K3s volume "+volume)
		}
		bridges, err := f.cli.NetworkList(ctx, networks)
		record(err, "find owned bridges")
		bridgeIDs := make([]string, 0, len(bridges.Items)+1)
		for _, bridge := range bridges.Items {
			if bridge.ID != f.bridgeID {
				bridgeIDs = append(bridgeIDs, bridge.ID)
				_, err := f.cli.NetworkRemove(ctx, bridge.ID, client.NetworkRemoveOptions{})
				record(err, "remove partially created bridge "+bridge.ID)
			}
		}
		if f.bridgeID != "" {
			bridgeIDs = append(bridgeIDs, f.bridgeID)
			_, err := f.cli.NetworkRemove(ctx, f.bridgeID, client.NetworkRemoveOptions{})
			record(err, "remove run bridge "+f.bridgeID)
		}
		if f.guest != "" {
			info, err := f.cli.ImageInspect(ctx, f.guest)
			record(err, "find guest image "+f.guest)
			if err == nil && info.Config != nil && info.Config.Labels[ownerLabel] == f.run {
				_, err := f.cli.ImageRemove(ctx, f.guest, client.ImageRemoveOptions{})
				record(err, "remove guest image "+f.guest)
			}
		}

		// Test leftovers independently of the removal responses, including
		// the anonymous volume IDs which have no test-owner label.
		for _, nodeID := range nodeIDs {
			_, err := f.cli.ContainerInspect(ctx, nodeID, client.ContainerInspectOptions{})
			errs = append(errs, absent(err, "K3s node "+nodeID))
		}
		for _, bridgeID := range bridgeIDs {
			_, err := f.cli.NetworkInspect(ctx, bridgeID, client.NetworkInspectOptions{})
			errs = append(errs, absent(err, "run bridge "+bridgeID))
		}
		for _, volume := range volumes {
			_, err := f.cli.VolumeInspect(ctx, volume, client.VolumeInspectOptions{})
			errs = append(errs, absent(err, "anonymous K3s volume "+volume))
		}
		if f.guest != "" {
			_, err := f.cli.ImageInspect(ctx, f.guest)
			errs = append(errs, absent(err, "guest tag "+f.guest))
		}
		nodes, err = f.cli.ContainerList(ctx, containers)
		record(err, "audit owned nodes")
		bridges, err = f.cli.NetworkList(ctx, networks)
		record(err, "audit owned bridges")
		guests, err := f.cli.ImageList(ctx, images)
		record(err, "audit owned images")
		if len(nodes.Items)+len(bridges.Items)+len(guests.Items) != 0 {
			errs = append(errs, fmt.Errorf("labelled resources remain: nodes=%d bridges=%d images=%d", len(nodes.Items), len(bridges.Items), len(guests.Items)))
		}
		fmt.Printf("OpenSandbox teardown: run=%s nodes=%v bridges=%v volumes=%v guest=%s\n", f.run, nodeIDs, bridgeIDs, volumes, f.guest)
	}

	if f.api != "" {
		errs = append(errs, closedListener(f.api))
		listeners = append(listeners, f.api)
	}
	if err := os.RemoveAll(f.scratch); err != nil {
		errs = append(errs, fmt.Errorf("remove scratch %s: %w", f.scratch, err))
	}
	if err := errors.Join(errs...); err != nil {
		return err
	}
	fmt.Printf("OpenSandbox cleanup verified: run=%s scratch=%s closed=%v\n", f.run, f.scratch, listeners)
	return nil
}

func closedListener(address string) error {
	conn, err := net.DialTimeout("tcp4", address, time.Second)
	if err == nil {
		_ = conn.Close()
		return fmt.Errorf("listener %s still accepts connections", address)
	}
	if !errors.Is(err, syscall.ECONNREFUSED) {
		return fmt.Errorf("audit listener %s: %w", address, err)
	}
	return nil
}

func absent(err error, resource string) error {
	if errdefs.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("audit %s: %w", resource, err)
	}
	return fmt.Errorf("%s remains after teardown", resource)
}
