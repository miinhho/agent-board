package app

import (
	"bytes"
	"crypto/sha256"
	"io"
	"path/filepath"
	"runtime"

	"github.com/miinhho/agent-board/internal/platform/vault"
	"golang.org/x/sys/windows"
)

// CheckManifest returns a fixed refusal category or an empty string on success.
// It does not activate any of the resolved services.
func CheckManifest(path string) string {
	return bootstrapFailureCategory(checkWindowsManifest(path))
}

func checkWindowsManifest(path string) error {
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	daemon, err := currentWindowsBootstrapDaemon()
	if err != nil {
		return err
	}
	raw, supervisor, err := readActiveWindowsEnrollment(daemon)
	if err != nil {
		return err
	}
	defer clear(raw[:cap(raw)])
	enrollment, err := decodeWindowsEnrollment(raw, daemon)
	if err != nil || path != enrollment.manifest {
		return errBootstrapCustody
	}
	manifest, err := readPinnedWindowsBootstrapFile(enrollment.manifest, enrollment.pin, maxManifestBytes, supervisor, daemon)
	if err != nil {
		return err
	}
	plan, err := parseBootstrapManifest(manifest, filepath.Dir(enrollment.manifest))
	if err != nil {
		return err
	}
	var in bootstrapInputs
	var inbox, workspace io.Reader
	var storage [7]windowsBootstrapPublicInput
	selected := plan.selectWindowsBootstrapPublic(&in, &inbox, &workspace, storage[:0])
	if len(selected) != len(enrollment.public) {
		return errBootstrapCustody
	}
	for _, input := range selected {
		if _, ok := enrollment.public[input.slot]; !ok {
			return errBootstrapCustody
		}
	}
	snapshot, err := plan.readWindowsNativeSnapshot(enrollment.custody, enrollment.pair)
	if err != nil {
		return err
	}
	for _, input := range selected {
		data, err := readPinnedWindowsBootstrapFile(input.path, enrollment.public[input.slot], maxCertificateBytes, supervisor, daemon)
		if err != nil {
			return err
		}
		*input.destination = bytes.NewReader(data)
	}
	if plan.access.remote != nil {
		in.accessCerts = make(map[Role]io.Reader, len(plan.access.remote.clients))
		if inbox != nil {
			in.accessCerts[Inbox] = inbox
		}
		if workspace != nil {
			in.accessCerts[Workspace] = workspace
		}
	}
	if _, err := plan.preflightSnapshot(in, snapshot); err != nil {
		return err
	}
	current, _, err := readActiveWindowsEnrollment(daemon)
	if err != nil {
		return err
	}
	defer clear(current[:cap(current)])
	if !bytes.Equal(current, raw) {
		return errBootstrapCustody
	}
	return nil
}

type windowsBootstrapPublicInput struct {
	slot, path  string
	destination *io.Reader
}

func (p bootstrapPlan) selectWindowsBootstrapPublic(in *bootstrapInputs, inbox, workspace *io.Reader, files []windowsBootstrapPublicInput) []windowsBootstrapPublicInput {
	if p.listenerTLS != nil {
		files = append(files, windowsBootstrapPublicInput{bootstrapPublicListener, p.listenerTLS.Cert, &in.listenerCert})
	}
	if access := p.access.remote; access != nil {
		files = append(files, windowsBootstrapPublicInput{bootstrapPublicAccessCA, access.ca, &in.accessCA})
		if client, ok := access.clients[Inbox]; ok {
			files = append(files, windowsBootstrapPublicInput{bootstrapPublicInbox, client.Cert, inbox})
		}
		if client, ok := access.clients[Workspace]; ok {
			files = append(files, windowsBootstrapPublicInput{bootstrapPublicWork, client.Cert, workspace})
		}
	}
	if p.workspace != nil {
		files = append(files, windowsBootstrapPublicInput{bootstrapPublicProvider, p.workspace.ca, &in.providerCA})
	}
	if p.telemetry != nil {
		files = append(files, windowsBootstrapPublicInput{bootstrapPublicOTLPCA, p.telemetry.ca, &in.otlpCA})
		if client := p.telemetry.clientTLS; client != nil {
			files = append(files, windowsBootstrapPublicInput{bootstrapPublicOTLPCert, client.Cert, &in.otlpClientCert})
		}
	}
	return files
}

func readPinnedWindowsBootstrapFile(path string, expected [sha256.Size]byte, limit int, supervisor, daemon *windows.SID) ([]byte, error) {
	file, err := vault.OpenWindowsSupervisorInput(path, supervisor, daemon)
	if err != nil {
		return nil, errBootstrapCustody
	}
	defer func() { _ = file.Close() }()
	data, err := io.ReadAll(io.LimitReader(file, int64(limit)+1))
	if err != nil || len(data) == 0 || len(data) > limit || sha256.Sum256(data) != expected {
		clear(data)
		return nil, errBootstrapCustody
	}
	return data, nil
}
