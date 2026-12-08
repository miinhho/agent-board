package opensandbox

import (
	"context"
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
	URL    string
	APIKey string
}

type Provider struct {
	connection sdk.ConnectionConfig
	lifecycle  *sdk.LifecycleClient
}

var _ workspace.Provider = (*Provider)(nil)

func New(cfg Config) (*Provider, error) {
	base, err := url.Parse(cfg.URL)
	if err != nil || (base.Scheme != "http" && base.Scheme != "https") || base.Hostname() == "" ||
		base.RawQuery != "" || base.ForceQuery || base.Fragment != "" || base.User != nil {
		return nil, fmt.Errorf("invalid OpenSandbox base URL: expected an HTTP(S) URL without credentials, query or fragment")
	}
	client := &http.Client{
		Transport: sdk.DefaultTransport(),
		CheckRedirect: func(*http.Request, []*http.Request) error {
			// Do not follow redirects that could resend a mutation or credentials.
			return errors.New("OpenSandbox redirects are not allowed")
		},
	}
	connection := sdk.ConnectionConfig{
		Domain:     strings.TrimRight(base.String(), "/"),
		Protocol:   base.Scheme,
		APIKey:     cfg.APIKey,
		HTTPClient: client,
	}
	lifecycle := sdk.NewLifecycleClient(connection.GetBaseURL()+"/"+sdk.APIVersion, connection.GetAPIKey(),
		sdk.WithHTTPClient(client), sdk.WithTimeout(connection.GetRequestTimeout()))
	return &Provider{connection: connection, lifecycle: lifecycle}, nil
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
	sandbox, err := sdk.ConnectSandbox(ctx, p.connection, providerID)
	if err != nil {
		return workspace.RunResult{}, classify("connect OpenSandbox sandbox", err)
	}
	result, err := sandbox.RunCommandWithOpts(ctx, sdk.RunCommandRequest{Argv: command.Argv, Envs: command.Env},
		&sdk.ExecutionHandlers{SkipAccumulation: true})
	if err != nil {
		return workspace.RunResult{}, fmt.Errorf("run OpenSandbox command: %w", err)
	}
	if result.Error != nil {
		// The SDK can infer an exit from error text; only a wire exit code proves one.
		if result.Error.ExitCode == nil {
			return workspace.RunResult{}, fmt.Errorf("OpenSandbox command failed without a process exit: %s", result.Error.Name)
		}
		return workspace.RunResult{ExitCode: *result.Error.ExitCode}, nil
	}
	if result.Complete.ExitCode == nil {
		return workspace.RunResult{}, errors.New("OpenSandbox completed without reporting a process exit code")
	}
	return workspace.RunResult{ExitCode: *result.Complete.ExitCode}, nil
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
