package config

import (
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
)

var otlpSignalNames = [...]string{"traces", "metrics", "logs"}

// OTLPSignalName is the wire path suffix for an explicit OTLP signal index.
func OTLPSignalName(index int) string { return otlpSignalNames[index] }

// ErrOTLPNotInBuild reports telemetry requested in a build without OTLP.
var ErrOTLPNotInBuild = errors.New("OTLP telemetry is not included in the sqlite_only build; use the full build")

// OTLPSignals identifies the explicitly selected exporter protocols.
type OTLPSignals uint8

// ParseOTLPSignals maps distinct supported names to a set, or zero on invalid input.
func ParseOTLPSignals(names []string) OTLPSignals {
	var chosen OTLPSignals
	for _, name := range names {
		var flag OTLPSignals
		for i, supported := range otlpSignalNames {
			if name == supported {
				flag = 1 << i
				break
			}
		}
		if flag == 0 || chosen&flag != 0 {
			return 0
		}
		chosen |= flag
	}
	return chosen
}

// The pinned HTTP exporters can read environment-backed client keys and CAs
// before options are applied. Check names only, and repeat this guard at the
// constructor boundary when activating the prepared exporters.
func (signals OTLPSignals) RejectAmbient() error {
	const prefix = "OTEL_EXPORTER_OTLP_"
	check := func(scope string) error {
		for _, setting := range [...]string{"ENDPOINT", "CERTIFICATE", "CLIENT_CERTIFICATE", "CLIENT_KEY", "HEADERS", "INSECURE", "COMPRESSION", "PROTOCOL", "TIMEOUT"} {
			name := prefix + scope + setting
			if _, exists := os.LookupEnv(name); exists {
				return fmt.Errorf("telemetry: ambient %s is not allowed with explicit OTLP configuration", name)
			}
		}
		return nil
	}
	if err := check(""); err != nil {
		return err
	}
	for i, signal := range otlpSignalNames {
		if signals&(1<<i) != 0 {
			if err := check(strings.ToUpper(signal) + "_"); err != nil {
				return err
			}
			if signal == "metrics" {
				for _, suffix := range [...]string{"METRICS_TEMPORALITY_PREFERENCE", "METRICS_DEFAULT_HISTOGRAM_AGGREGATION"} {
					if _, exists := os.LookupEnv(prefix + suffix); exists {
						return fmt.Errorf("telemetry: ambient %s is not allowed with explicit OTLP configuration", prefix+suffix)
					}
				}
			}
		}
	}
	return nil
}

// OTLPReady carries validated explicit exporter settings to application startup.
type OTLPReady struct {
	Endpoints               [len(otlpSignalNames)]string
	Signals                 OTLPSignals
	HeaderName, HeaderValue string
	TLS                     *tls.Config
	TraceSampleRatio        *float64
}

func (OTLPReady) Format(out fmt.State, _ rune) {
	_, _ = io.WriteString(out, "[redacted OTLP settings]")
}
