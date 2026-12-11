package main

import (
	"bytes"
	"runtime"
	"strings"
	"testing"
)

func TestConfigCheckRefusesDuplicateAndLegacyFlagsWithoutEcho(t *testing.T) {
	const canary = "config-input-canary-not-for-terminal"
	for _, args := range [][]string{
		{"check", "--manifest", "deployment.json", "--manifest", canary},
		{"check", "--config", canary},
		{"check", "--manifest", "--" + canary},
		{"check", "--manifest=" + canary},
		{"serve", "--manifest", canary},
	} {
		var out, diag bytes.Buffer
		if code := runConfigCommand(args, &out, &diag); code != 2 || out.Len() != 0 ||
			!strings.Contains(diag.String(), "arguments-invalid") || strings.Contains(diag.String(), canary) {
			t.Fatal("manifest check did not refuse the invalid argv without echoing it")
		}
	}
}

func TestConfigCheckRefusesUnenrolledPathWithoutEcho(t *testing.T) {
	var out, diag bytes.Buffer
	code := runConfigCommand([]string{"check", "--manifest", "unenrolled-path-canary.json"}, &out, &diag)
	want := "config check: source-unsupported\n"
	if runtime.GOOS == "windows" && runtime.GOARCH == "amd64" {
		want = "config check: secret-custody\n"
	}
	if code != 2 || out.Len() != 0 || diag.String() != want {
		t.Fatal("config check did not fail closed at the process diagnostic boundary")
	}
}
