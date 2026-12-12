package opensandbox

import (
	"context"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"time"

	sdk "github.com/alibaba/OpenSandbox/sdks/sandbox/go"
	"github.com/miinhho/agent-board/internal/workspace"
)

const referenceKey = "agent-board-workspace"

// Config uses the provider base URL without the /v1 API suffix.
type Config struct {
	URL               string
	APIKey            string
	AllowLoopbackHTTP bool
	TLS               *TLSConfig

	// Enable only when every execd endpoint emits all foreground output before
	// its native explicit zero exit event.
	ApprovedCommandOutputCompleteOnExit bool
}

// TLSConfig selects explicit HTTPS trust for the lifecycle and direct execd clients.
// Execd verifies the hostname of each advertised endpoint, not LifecycleServerName.
type TLSConfig struct {
	LifecycleRootCAs    *x509.CertPool
	LifecycleServerName string
	ExecdRootCAs        *x509.CertPool
}

// Validate checks the base URL and transport policy without constructing a client.
func (cfg Config) Validate() error {
	_, err := cfg.parseBaseURL()
	return err
}

func (cfg Config) parseBaseURL() (*url.URL, error) {
	base, err := url.Parse(cfg.URL)
	if err != nil || (base.Scheme != "http" && base.Scheme != "https") || base.Hostname() == "" ||
		base.RawQuery != "" || base.ForceQuery || base.Fragment != "" || base.User != nil {
		return nil, errors.New("invalid OpenSandbox base URL: expected an HTTP(S) URL without credentials, query or fragment")
	}
	if cfg.TLS != nil {
		if cfg.AllowLoopbackHTTP {
			return nil, errors.New("OpenSandbox explicit TLS cannot allow loopback HTTP")
		}
		if cfg.TLS.LifecycleRootCAs == nil || strings.TrimSpace(cfg.TLS.LifecycleServerName) == "" || cfg.TLS.ExecdRootCAs == nil {
			return nil, errors.New("OpenSandbox explicit TLS requires lifecycle roots and server name and execd roots")
		}
	}
	if err := checkTransportURL(base, cfg.AllowLoopbackHTTP); err != nil {
		return nil, fmt.Errorf("invalid OpenSandbox base URL: %w", err)
	}
	return base, nil
}

type Provider struct {
	connection                   sdk.ConnectionConfig
	lifecycle                    *sdk.LifecycleClient
	approvedOutputCompleteOnExit bool
}

var _ workspace.Provider = (*Provider)(nil)

func New(cfg Config) (*Provider, error) {
	base, err := cfg.parseBaseURL()
	if err != nil {
		return nil, err
	}
	var lifecycleClient, execdClient *http.Client
	if cfg.TLS == nil {
		lifecycleClient = newHTTPClient(cfg.AllowLoopbackHTTP, nil, "")
		execdClient = lifecycleClient
	} else {
		lifecycleClient = newHTTPClient(false, cfg.TLS.LifecycleRootCAs, cfg.TLS.LifecycleServerName)
		execdClient = newHTTPClient(false, cfg.TLS.ExecdRootCAs, "")
	}
	connection := sdk.ConnectionConfig{
		Protocol:   base.Scheme,
		HTTPClient: execdClient,
	}
	// Resolve a fresh endpoint and its credentials for each command operation.
	lifecycle := sdk.NewLifecycleClientWithCache(strings.TrimRight(base.String(), "/")+"/"+sdk.APIVersion,
		cfg.APIKey, nil, sdk.WithHTTPClient(lifecycleClient), sdk.WithTimeout(sdk.DefaultRequestTimeout))
	return &Provider{connection: connection, lifecycle: lifecycle, approvedOutputCompleteOnExit: cfg.ApprovedCommandOutputCompleteOnExit}, nil
}

func (p *Provider) Create(ctx context.Context, reference, image string, ttl time.Duration) (workspace.Runtime, error) {
	seconds := int(ttl / time.Second)
	info, err := p.lifecycle.CreateSandbox(ctx, sdk.CreateSandboxRequest{
		Image:          &sdk.ImageSpec{URI: image},
		Timeout:        &seconds,
		SecureAccess:   true,
		Metadata:       map[string]string{referenceKey: reference},
		Entrypoint:     sdk.DefaultEntrypoint,
		ResourceLimits: sdk.DefaultResourceLimits,
	})
	if err != nil {
		var apiErr *sdk.APIError
		if errors.As(err, &apiErr) {
			switch apiErr.StatusCode {
			case http.StatusBadRequest, http.StatusUnauthorized, http.StatusForbidden, http.StatusUnprocessableEntity:
				return workspace.Runtime{}, fmt.Errorf("%w: %w", workspace.ErrCreateRejected, err)
			}
		}
		return workspace.Runtime{}, fmt.Errorf("create OpenSandbox sandbox: %w", err)
	}
	return runtime(info)
}

func (p *Provider) Find(ctx context.Context, reference string) (workspace.Runtime, error) {
	result, err := p.lifecycle.ListSandboxes(ctx, sdk.ListOptions{
		Metadata: map[string]string{referenceKey: reference},
		PageSize: 2,
	})
	if err != nil {
		return workspace.Runtime{}, fmt.Errorf("find OpenSandbox sandbox: %w", err)
	}
	if len(result.Items) == 0 {
		return workspace.Runtime{}, workspace.ErrNotFound
	}
	if len(result.Items) != 1 || result.Pagination.HasNextPage || result.Items[0].Metadata[referenceKey] != reference {
		return workspace.Runtime{}, errors.New("OpenSandbox did not return a unique sandbox matching the workspace reference")
	}
	return runtime(&result.Items[0])
}

func (p *Provider) Get(ctx context.Context, providerID string) (workspace.Runtime, error) {
	info, err := p.lifecycle.GetSandbox(ctx, providerID)
	if err != nil {
		return workspace.Runtime{}, classify("get OpenSandbox sandbox", err)
	}
	return runtime(info)
}

func (p *Provider) Delete(ctx context.Context, providerID string) error {
	if err := p.lifecycle.DeleteSandbox(ctx, providerID); err != nil {
		return classify("delete OpenSandbox sandbox", err)
	}
	return nil
}

func (p *Provider) Run(ctx context.Context, providerID string, command workspace.Command) (workspace.RunResult, error) {
	return p.RunAttempt(ctx, providerID, command, nil, nil)
}

func (p *Provider) RunDirect(ctx context.Context, providerID string, command workspace.Command, beforeSubmit func() error) (workspace.RunResult, error) {
	return p.RunAttempt(ctx, providerID, command, beforeSubmit, nil)
}

// Execd's maxScanLineBytes is 16 MiB per fragment. JSON can use six bytes
// per source byte; leave room for the event envelope and delimiters.
const execdOutputFrameLimit = 6*(16<<20) + 1024

func (p *Provider) RunAttempt(ctx context.Context, providerID string, command workspace.Command, beforeSubmit func() error, started func(string) error) (workspace.RunResult, error) {
	transport := &commandTransport{base: p.connection.HTTPClient.Transport, frameLimit: execdOutputFrameLimit, streamLimit: -1}
	client, err := p.commandClient(ctx, providerID, transport)
	if err != nil {
		return workspace.RunResult{}, classify("connect OpenSandbox sandbox", err)
	}
	if beforeSubmit != nil {
		if err := beforeSubmit(); err != nil {
			return workspace.RunResult{}, err
		}
	}
	request := sdk.RunCommandRequest{Argv: command.Argv, Envs: command.Env}
	if started != nil {
		// Bound the provider command itself even if the stream is lost before
		// init. Closing an HTTP request alone does not enforce this deadline.
		if deadline, ok := ctx.Deadline(); ok {
			request.Timeout = max(1, time.Until(deadline).Milliseconds())
		}
	}
	exitCode, err := runForeground(ctx, client, request, started)
	if err != nil {
		return workspace.RunResult{}, fmt.Errorf("run OpenSandbox command: %w", err)
	}
	return workspace.RunResult{ExitCode: exitCode}, nil
}

func runForeground(ctx context.Context, client *sdk.ExecdClient, request sdk.RunCommandRequest, started func(string) error) (int, error) {
	var exitCode *int
	err := client.RunCommand(ctx, request, func(event sdk.StreamEvent) error {
		// The SDK can dispatch a partial event when a canceled body stops.
		if err := ctx.Err(); err != nil {
			return err
		}
		type exit struct {
			Name     string `json:"ename"`
			ExitCode *int   `json:"exit_code"`
		}
		var payload struct {
			exit
			Type  string `json:"type"`
			Error *exit  `json:"error"`
		}
		if err := json.Unmarshal([]byte(event.Data), &payload); err != nil {
			return fmt.Errorf("decode OpenSandbox command event: %w", err)
		}
		if payload.Type == "" {
			return errors.New("OpenSandbox command event has no type")
		}
		switch payload.Type {
		case "init":
			if started != nil {
				var init sdk.ExecutionInit
				if err := json.Unmarshal([]byte(event.Data), &init); err != nil {
					return fmt.Errorf("decode OpenSandbox command init: %w", err)
				}
				return started(init.ID)
			}
			return nil
		case "execution_complete":
			if payload.ExitCode == nil {
				return errors.New("OpenSandbox completed without reporting a process exit code")
			}
		case "error":
			detail := payload.exit // Older servers also sent a flat error object.
			if payload.Error != nil {
				detail = *payload.Error
			}
			if detail.ExitCode == nil {
				return fmt.Errorf("OpenSandbox command failed without a process exit: %s", detail.Name)
			}
			payload.ExitCode = detail.ExitCode
		default:
			return nil // Ignore output and other non-terminal events.
		}
		if exitCode != nil {
			return errors.New("OpenSandbox reported multiple process exits")
		}
		exitCode = payload.ExitCode
		return nil
	})
	if err != nil {
		return 0, err
	}
	if exitCode == nil {
		return 0, sdk.ErrIncompleteCommand
	}
	return *exitCode, nil
}

func (p *Provider) StopCommand(ctx context.Context, providerID, handle string) (bool, error) {
	client, err := p.commandClient(ctx, providerID, p.connection.HTTPClient.Transport)
	if err != nil {
		return false, err
	}
	// The interrupt may have raced a natural exit or lost a previous reply.
	// Acknowledgment alone (including a 404) is not evidence of termination.
	interruptErr := client.InterruptCommand(ctx, handle)
	for {
		state, err := client.GetCommandStatus(ctx, handle)
		if err != nil {
			return false, err
		}
		if state.ID != handle {
			return false, errors.New("OpenSandbox returned status for a different command")
		}
		if !state.Running {
			return state.FinishedAt != nil && !state.FinishedAt.IsZero(), nil
		}
		if interruptErr != nil {
			return false, interruptErr
		}
		select {
		case <-ctx.Done():
			return false, ctx.Err()
		case <-time.After(100 * time.Millisecond):
		}
	}
}

func runtime(info *sdk.SandboxInfo) (workspace.Runtime, error) {
	if info.ID == "" || info.ExpiresAt == nil || info.ExpiresAt.IsZero() {
		return workspace.Runtime{}, errors.New("OpenSandbox returned a sandbox without an ID or expiration")
	}
	return workspace.Runtime{ID: info.ID, State: string(info.Status.State), ExpiresAt: *info.ExpiresAt}, nil
}

func classify(operation string, err error) error {
	var apiErr *sdk.APIError
	if errors.As(err, &apiErr) && apiErr.StatusCode == http.StatusNotFound {
		return workspace.ErrNotFound
	}
	return fmt.Errorf("%s: %w", operation, err)
}
