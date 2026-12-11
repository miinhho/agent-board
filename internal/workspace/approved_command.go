package workspace

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"regexp"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/miinhho/agent-board/internal/platform/identity"
)

var (
	ErrInvalidCommandInput   = errors.New("invalid approved command input")
	ErrCommandOutputOverflow = errors.New("approved command output exceeds its limit")
	ErrCommandNonzeroExit    = errors.New("approved command exited with a nonzero status")
	ErrCommandDeadline       = errors.New("approved command deadline exceeded")
	ErrInvalidCommandOutput  = errors.New("invalid approved command output")
	ErrCommandUnavailable    = errors.New("approved command sandbox unavailable")
	ErrCommandCleanup        = errors.New("approved command sandbox deletion request unconfirmed")
)

const (
	approvedInputLimit  = 64 << 10 // One JSON argv item must fit the platform's argument limit.
	approvedOutputLimit = 1 << 20
	approvedTimeoutMax  = 5 * time.Minute
	approvedCleanupTime = 5 * time.Second
)

var pinnedImage = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9._:/-]*@sha256:[a-f0-9]{64}$`)

// ApprovedCommandDefinition is deployment policy, never request data. Argv must
// identify a program that treats its final argument as JSON data, not code.
type ApprovedCommandDefinition struct {
	Image          string
	Argv           []string
	MaxInputBytes  int
	MaxOutputBytes int
	Timeout        time.Duration
}

func (d ApprovedCommandDefinition) Validate() error {
	if !pinnedImage.MatchString(d.Image) {
		return fmt.Errorf("%w: approved command image must be pinned by sha256 digest", ErrInvalidArgument)
	}
	if err := validateCommand(Command{Argv: d.Argv}); err != nil {
		return err
	}
	if d.MaxInputBytes < 1 || d.MaxInputBytes > approvedInputLimit || d.MaxOutputBytes < 1 || d.MaxOutputBytes > approvedOutputLimit {
		return fmt.Errorf("%w: approved command requires input and output limits of at most %d and %d bytes respectively", ErrInvalidArgument, approvedInputLimit, approvedOutputLimit)
	}
	if d.Timeout <= 0 || d.Timeout > approvedTimeoutMax {
		return fmt.Errorf("%w: approved command timeout must be positive and at most %v", ErrInvalidArgument, approvedTimeoutMax)
	}
	return nil
}

// ValidateApprovedCommandInput checks the raw JSON before a backend call. Reject
// duplicate keys so a schema validator and the program cannot choose different
// values for the same field when the input is forwarded unchanged.
func ValidateApprovedCommandInput(input json.RawMessage, maxBytes int) error {
	if len(input) > maxBytes {
		return fmt.Errorf("%w: input exceeds its byte limit", ErrInvalidCommandInput)
	}
	object := bytes.TrimLeft(input, " \t\r\n")
	if len(object) == 0 || object[0] != '{' || !utf8.Valid(input) {
		return fmt.Errorf("%w: expected one JSON object", ErrInvalidCommandInput)
	}
	decoder := json.NewDecoder(bytes.NewReader(object))
	decoder.UseNumber()
	if _, err := decoder.Token(); err != nil || !uniqueJSONContainer(decoder, '{') ||
		len(bytes.TrimLeft(object[decoder.InputOffset():], " \t\r\n")) != 0 {
		return fmt.Errorf("%w: expected one JSON object with unique keys", ErrInvalidCommandInput)
	}
	return nil
}

func uniqueJSONContainer(decoder *json.Decoder, open json.Delim) bool {
	var names map[string]struct{}
	for decoder.More() {
		if open == '{' {
			token, err := decoder.Token()
			name, ok := token.(string)
			if err != nil || !ok {
				return false
			}
			if _, duplicate := names[name]; duplicate {
				return false
			}
			if names == nil {
				names = make(map[string]struct{})
			}
			names[name] = struct{}{}
		}
		token, err := decoder.Token()
		if err != nil {
			return false
		}
		if child, ok := token.(json.Delim); ok && !uniqueJSONContainer(decoder, child) {
			return false
		}
	}
	end, err := decoder.Token()
	return err == nil && (open == '{' && end == json.Delim('}') || open == '[' && end == json.Delim(']'))
}

// ApprovedCommandProvider is the optional bounded output capability of the
// workspace provider. It must run literal argv in the given private sandbox,
// bound the stream and decoded output, and report success only after a zero exit.
// It must never return partial stdout on failure. Cancellation is not termination.
type ApprovedCommandProvider interface {
	RunApproved(ctx context.Context, providerID string, argv []string, maxOutputBytes int) ([]byte, error)
}

// ApprovedCommand carries the configured policy for one isolated command.
// The caller identity is supplied by a trusted transport or joined service.
type ApprovedCommand struct {
	Definition ApprovedCommandDefinition
	Policy     ApprovedCommandPolicy
}

type ApprovedCommandPolicy interface {
	Permits(identity.Actor) bool
	InputAllowed(json.RawMessage) bool
	OutputAllowed(json.RawMessage) bool
}

// ApprovedCommandTarget identifies an installed Workspace command.
type ApprovedCommandTarget struct {
	ID, Revision string
}

// ApprovedCommands resolves only commands installed by the deployment and
// executes them under their Workspace policy, regardless of transport.
type ApprovedCommands struct {
	service  *Service
	commands map[ApprovedCommandTarget]ApprovedCommand
}

func NewApprovedCommands(service *Service, commands map[ApprovedCommandTarget]ApprovedCommand) *ApprovedCommands {
	return &ApprovedCommands{service: service, commands: commands}
}

func (r *ApprovedCommands) ImageDigest(id, revision string) (string, bool) {
	command, ok := r.commands[ApprovedCommandTarget{ID: id, Revision: revision}]
	_, digest, _ := strings.Cut(command.Definition.Image, "@")
	return digest, ok
}

func (r *ApprovedCommands) Invoke(ctx context.Context, caller identity.Actor, id, revision string, input json.RawMessage) (json.RawMessage, error) {
	command, ok := r.commands[ApprovedCommandTarget{ID: id, Revision: revision}]
	if !ok {
		return nil, ErrNotFound
	}
	if !command.Policy.Permits(caller) {
		return nil, ErrNotFound
	}
	if !command.Policy.InputAllowed(input) {
		return nil, ErrInvalidCommandInput
	}
	result, err := r.service.RunApprovedCommand(ctx, caller, command.Definition, input)
	if err == nil && !command.Policy.OutputAllowed(result) {
		return nil, ErrInvalidCommandOutput
	}
	return result, err
}

// RunApprovedCommand creates a fresh private sandbox for this caller. It does
// not use the mutable workspace store, publish an ID, or retry sandbox creation.
func (s *Service) RunApprovedCommand(ctx context.Context, caller identity.Actor, definition ApprovedCommandDefinition, input json.RawMessage) (result json.RawMessage, err error) {
	if err := authorize(caller); err != nil {
		return nil, err
	}
	if err := definition.Validate(); err != nil {
		return nil, err
	}
	if err := ValidateApprovedCommandInput(input, definition.MaxInputBytes); err != nil {
		return nil, err
	}
	provider, ok := s.provider.(ApprovedCommandProvider)
	if !ok {
		return nil, ErrCommandUnavailable
	}

	ctx, cancel := context.WithTimeout(ctx, definition.Timeout)
	defer cancel()
	if err := ctx.Err(); err != nil {
		return nil, approvedCommandError(err)
	}

	// Bind the unique provider reference to the caller's namespace and user
	// without disclosing either as metadata on the sandbox.
	key := strconv.Itoa(len(caller.Namespace)) + ":" + caller.Namespace + caller.SubjectID + "\x00" + rand.Text()
	hash := sha256.Sum256([]byte(key))
	reference := "approved-" + hex.EncodeToString(hash[:20])
	ttl := min(s.maxTTL, max(time.Minute, (definition.Timeout+approvedCleanupTime+time.Second-1).Truncate(time.Second)))
	runtime, createErr := s.provider.Create(ctx, reference, definition.Image, ttl)
	if !errors.Is(createErr, ErrCreateRejected) {
		defer func() {
			if cleanupErr := s.requestApprovedSandboxDeletion(ctx, reference, runtime.ID); cleanupErr != nil {
				result = nil
				err = errors.Join(err, cleanupErr)
			}
		}()
	}
	if createErr != nil || runtime.ID == "" {
		if ctx.Err() != nil {
			return nil, approvedCommandError(ctx.Err())
		}
		return nil, approvedCommandError(createErr)
	}

	runCtx, stop := context.WithDeadline(ctx, runtime.ExpiresAt)
	defer stop()
	if err := runCtx.Err(); err != nil {
		return nil, approvedCommandError(err)
	}
	argv := make([]string, len(definition.Argv)+1)
	copy(argv, definition.Argv)
	argv[len(definition.Argv)] = string(input)
	stdout, runErr := provider.RunApproved(runCtx, runtime.ID, argv, definition.MaxOutputBytes)
	if runCtx.Err() != nil {
		return nil, approvedCommandError(runCtx.Err())
	}
	if runErr != nil {
		return nil, approvedCommandError(runErr)
	}
	if len(stdout) > definition.MaxOutputBytes {
		return nil, ErrCommandOutputOverflow
	}
	if !utf8.Valid(stdout) || !json.Valid(stdout) {
		return nil, ErrInvalidCommandOutput
	}
	return stdout, nil
}

func (s *Service) requestApprovedSandboxDeletion(ctx context.Context, reference, providerID string) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), approvedCleanupTime)
	defer cancel()
	outcome := "unconfirmed"
	defer func() {
		// Lifecycle acknowledgements describe the request, not the runtime.
		slog.InfoContext(ctx, "approved command sandbox cleanup", "reference", reference,
			"deletion_request", outcome, "runtime_exit", "unconfirmed")
	}()
	if providerID == "" {
		// An ambiguous create can complete after this lookup; its finite TTL
		// remains the backstop even when the provider cannot find it yet.
		find := s.provider.Find
		if p, ok := s.provider.(interface {
			FindForDeletion(context.Context, string) (Runtime, error)
		}); ok {
			// Some providers can recover an orphan's deletion reference but
			// cannot reissue the credential needed for command execution.
			find = p.FindForDeletion
		}
		runtime, err := find(ctx, reference)
		if err != nil || runtime.ID == "" {
			return ErrCommandCleanup
		}
		providerID = runtime.ID
	}
	switch err := s.provider.Delete(ctx, providerID); {
	case err == nil:
		outcome = "accepted"
	case errors.Is(err, ErrNotFound):
		outcome = "not_found"
	default:
		return ErrCommandCleanup
	}
	return nil
}

// Keep sandbox identifiers, provider credentials, and process output out of
// errors returned to the caller, while preserving the public outcome class.
func approvedCommandError(err error) error {
	switch {
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, ErrCommandDeadline):
		return fmt.Errorf("%w: %w", ErrCommandDeadline, context.DeadlineExceeded)
	case errors.Is(err, context.Canceled):
		return context.Canceled
	case errors.Is(err, ErrCommandOutputOverflow):
		return ErrCommandOutputOverflow
	case errors.Is(err, ErrCommandNonzeroExit):
		return ErrCommandNonzeroExit
	case errors.Is(err, ErrInvalidCommandOutput):
		return ErrInvalidCommandOutput
	default:
		return ErrCommandUnavailable
	}
}
