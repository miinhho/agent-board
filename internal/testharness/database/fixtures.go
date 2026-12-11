package main

import (
	"context"
	"crypto/rand"
	"database/sql"
	"errors"
	"fmt"
	"log"
	"net"
	"net/netip"
	"net/url"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/containerd/errdefs"
	_ "github.com/go-sql-driver/mysql"
	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/network"
	"github.com/moby/moby/client"
	"github.com/testcontainers/testcontainers-go"
)

const (
	fixtureLabel   = "agent-board.database-test"
	startupTimeout = 150 * time.Second
	cleanupTimeout = 4 * time.Second
)

var loopback = netip.AddrFrom4([4]byte{127, 0, 0, 1})

type fixture struct {
	name, image, driver string
	port                network.Port
	containerEnv        map[string]string
	dsnKey, dsnTemplate string
	cmd                 []string
	files               []testcontainers.ContainerFile
	id                  string
	createAttempted     bool
}

func withDatabases(ctx context.Context, mysqlTLS bool, run func([]string) error) (err error) {
	invocation := strings.ToLower(rand.Text())
	// Set this before the first Testcontainers API call, which caches its config.
	// A default Ryuk session can be shared by processes with the same parent.
	const sessionKey = "TESTCONTAINERS_SESSION_ID"
	originalSession, hadSession := os.LookupEnv(sessionKey)
	if err := os.Setenv(sessionKey, rand.Text()); err != nil {
		return err
	}

	startup, cancel := context.WithTimeout(ctx, startupTimeout)
	defer cancel()
	docker, err := testcontainers.NewDockerClientWithOpts(startup)
	if err != nil {
		return fmt.Errorf("connect to Docker: %w", err)
	}
	defer func() { _ = docker.Close() }()
	if !localDocker(docker.DaemonHost()) {
		return errors.New("database fixtures require a local Docker daemon")
	}
	// A missing bridge would cause Testcontainers to create a shared fallback
	// network. Use the standard local bridge without owning any networks.
	if _, err := docker.NetworkInspect(startup, "bridge", client.NetworkInspectOptions{}); err != nil {
		return fmt.Errorf("inspect Docker bridge: %w", err)
	}

	mysql, _ := network.PortFrom(3306, network.TCP)
	postgres, _ := network.PortFrom(5432, network.TCP)
	fixtures := []fixture{
		{
			name:         "agent-board-db-" + invocation + "-mysql",
			image:        "mysql:8.4",
			driver:       "mysql",
			port:         mysql,
			containerEnv: map[string]string{"MYSQL_ROOT_PASSWORD": "local-test", "MYSQL_ROOT_HOST": "%"},
			dsnKey:       "AGENT_BOARD_TEST_MYSQL_DSN",
			dsnTemplate:  "root:local-test@tcp(%s)/mysql",
		},
		{
			name:         "agent-board-db-" + invocation + "-postgres",
			image:        "postgres:17",
			driver:       "pgx",
			port:         postgres,
			containerEnv: map[string]string{"POSTGRES_PASSWORD": "local-test"},
			dsnKey:       "AGENT_BOARD_TEST_POSTGRES_DSN",
			dsnTemplate:  "postgres://postgres:local-test@%s/postgres?sslmode=disable",
		},
	}
	var tlsFixture *mysqlTLSFixture
	if mysqlTLS {
		tlsFixture, err = newMySQLTLSFixture(invocation)
		if err != nil {
			return err
		}
		fixtures[0].cmd = tlsFixture.serverArgs()
		fixtures[0].files = tlsFixture.serverFiles()
		noTLS := fixtures[0]
		noTLS.name += "-plaintext"
		noTLS.cmd = []string{"--tls-version="}
		noTLS.files = tlsFixture.plaintextFiles()
		fixtures = append(fixtures, noTLS)
	}
	defer func() { err = errors.Join(err, cleanFixtures(docker.Client, invocation, fixtures)) }()
	env := make([]string, 0, 3)
	var tlsDSN, plaintextDSN string
	for i := range fixtures {
		f := &fixtures[i]
		dsn, err := f.start(startup, invocation)
		if err != nil {
			return fmt.Errorf("start %s fixture: %w", f.image, err)
		}
		if tlsFixture != nil {
			switch i {
			case 0:
				tlsDSN = dsn
			case len(fixtures) - 1:
				plaintextDSN = dsn
				continue
			}
		}
		env = append(env, f.dsnKey+"="+dsn)
	}
	if tlsFixture != nil {
		path, err := tlsFixture.writeConfig(tlsDSN, plaintextDSN)
		if err != nil {
			return err
		}
		defer func() { err = errors.Join(err, os.Remove(path)) }()
		env = append(env, "AGENT_BOARD_TEST_MYSQL_TLS_FIXTURE="+path)
	}
	cancel()
	// Do not propagate this runner's Ryuk ownership to the arbitrary child.
	if hadSession {
		err = os.Setenv(sessionKey, originalSession)
	} else {
		err = os.Unsetenv(sessionKey)
	}
	if err != nil {
		return err
	}
	return run(env)
}

func localDocker(host string) bool {
	u, err := url.Parse(host)
	if err != nil {
		return false
	}
	switch u.Scheme {
	case "unix":
		return u.Host == ""
	case "npipe":
		return u.Host == "" && strings.HasPrefix(u.Path, "//./pipe/")
	case "tcp":
		ip, err := netip.ParseAddr(u.Hostname())
		return u.Hostname() == "localhost" || (err == nil && ip.IsLoopback())
	default:
		return false
	}
}

func (f *fixture) start(ctx context.Context, invocation string) (string, error) {
	c, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		ProviderType: testcontainers.ProviderDocker,
		Started:      true,
		ContainerRequest: testcontainers.ContainerRequest{
			Image:        f.image,
			Name:         f.name,
			Env:          f.containerEnv,
			Cmd:          f.cmd,
			Files:        f.files,
			Labels:       map[string]string{fixtureLabel: invocation},
			ExposedPorts: []string{f.port.String()},
			HostConfigModifier: func(cfg *container.HostConfig) {
				cfg.PortBindings = network.PortMap{f.port: {{HostIP: loopback, HostPort: "0"}}}
			},
			LifecycleHooks: []testcontainers.ContainerLifecycleHooks{{
				PreCreates: []testcontainers.ContainerRequestHook{
					func(ctx context.Context, _ testcontainers.ContainerRequest) error {
						if err := ctx.Err(); err != nil {
							return err
						}
						f.createAttempted = true
						return nil
					},
				},
			}},
		},
	})
	if c != nil {
		f.id = c.GetContainerID()
	}
	if err != nil {
		return "", err
	}
	info, err := c.Inspect(ctx)
	if err != nil {
		return "", fmt.Errorf("inspect published port: %w", err)
	}
	address, err := publishedAddress(info.NetworkSettings, f.port)
	if err != nil {
		return "", err
	}
	dsn := fmt.Sprintf(f.dsnTemplate, address)
	if err := awaitSQL(ctx, f.driver, dsn); err != nil {
		return "", err
	}
	log.Printf("database fixture ready: %s on %s (label %s=%s)", f.name, address, fixtureLabel, invocation)
	return dsn, nil
}

func publishedAddress(settings *container.NetworkSettings, port network.Port) (string, error) {
	if settings != nil {
		for exposed, bindings := range settings.Ports {
			if exposed != port && len(bindings) != 0 {
				return "", fmt.Errorf("unexpected published port %s", exposed)
			}
		}
		bindings := settings.Ports[port]
		if len(bindings) == 1 && bindings[0].HostIP == loopback {
			if n, err := strconv.ParseUint(bindings[0].HostPort, 10, 16); err == nil && n != 0 {
				return net.JoinHostPort(loopback.String(), bindings[0].HostPort), nil
			}
		}
	}
	return "", fmt.Errorf("expected exactly one dynamic IPv4 loopback binding for %s", port)
}

func awaitSQL(ctx context.Context, driver, dsn string) error {
	db, err := sql.Open(driver, dsn)
	if err != nil {
		return fmt.Errorf("open SQL readiness connection: %w", err)
	}
	defer func() { _ = db.Close() }()
	ticker := time.NewTicker(200 * time.Millisecond)
	defer ticker.Stop()
	for {
		attempt, cancel := context.WithTimeout(ctx, time.Second)
		var one int
		err := db.QueryRowContext(attempt, "SELECT 1").Scan(&one)
		cancel()
		if err == nil && one == 1 {
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("wait for authenticated SQL readiness: %w", context.Cause(ctx))
		case <-ticker.C:
		}
	}
}

func cleanFixtures(docker *client.Client, invocation string, fixtures []fixture) error {
	var result error
	for _, f := range slices.Backward(fixtures) {
		if !f.createAttempted && f.id == "" {
			continue
		}
		ctx, cancel := context.WithTimeout(context.Background(), cleanupTimeout)
		err := f.remove(ctx, docker, invocation)
		cancel()
		if err != nil {
			result = errors.Join(result, fmt.Errorf("remove %s fixture: %w", f.name, err))
		}
	}
	return result
}

func (f fixture) remove(ctx context.Context, docker *client.Client, invocation string) error {
	id := f.id
	if id == "" {
		// Docker may have accepted Create even though we did not get a response.
		// Give an in-flight create a chance to reach the engine's name index.
		reconcile := time.NewTimer(time.Second)
		defer reconcile.Stop()
		ticker := time.NewTicker(100 * time.Millisecond)
		defer ticker.Stop()
		for {
			info, err := docker.ContainerInspect(ctx, f.name, client.ContainerInspectOptions{})
			if err == nil {
				if info.Container.Name != "/"+f.name || info.Container.Config == nil || info.Container.Config.Labels[fixtureLabel] != invocation {
					return errors.New("container has unexpected ownership; refusing to remove it")
				}
				id = info.Container.ID
				break
			}
			if !errdefs.IsNotFound(err) {
				return err
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-reconcile.C:
				return nil
			case <-ticker.C:
			}
		}
	}
	_, err := docker.ContainerRemove(ctx, id, client.ContainerRemoveOptions{Force: true, RemoveVolumes: true})
	if errdefs.IsNotFound(err) {
		return nil
	}
	return err
}
