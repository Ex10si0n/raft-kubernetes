package main

import (
	"bytes"
	"io"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// TestU1_YAMLParsing checks that rkctl correctly parses a JSON/YAML manifest
// and prints the expected POST URL. We invoke rkctl with --dry-run to avoid
// making an actual HTTP request during the test.
func TestU1_YAMLParsing(t *testing.T) {
	manifest := filepath.Join("..", "test", "nginx-svc.json")

	cmd := exec.Command("go", "run", "../rkctl", "apply", "-f", manifest, "--dry-run")

	var out bytes.Buffer
	cmd.Stdout = &out
	cmd.Stderr = &out

	if err := cmd.Run(); err != nil {
		t.Fatalf("rkctl failed: %v\n%s", err, out.String())
	}

	want := "will POST: http://localhost:7001/svc/apply (dry-run)"
	if !strings.Contains(out.String(), want) {
		t.Fatalf("unexpected rkctl output.\nwant substring: %q\ngot:\n%s", want, out.String())
	}
}

// TestU1_CLIFlags exercises global flags and sub‑commands. All sub‑commands
// are executed with --dry-run so the test remains self‑contained.
func TestU1_CLIFlags(t *testing.T) {
	// Silence CLI output
	rootCmd.SetOut(io.Discard)
	rootCmd.SetErr(io.Discard)

	svcPath := filepath.Join("..", "test", "nginx-svc.json")

	cases := []struct {
		name      string
		args      []string
		wantError bool
	}{
		{"global api flag", []string{"--api", "http://1.2.3.4:9090"}, false},
		{"apply success", []string{"apply", "-f", svcPath, "--dry-run"}, false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			// reset global state between sub‑tests
			apiAddr = "http://localhost:8080"
			rootCmd.SetArgs(tc.args)
			err := rootCmd.Execute()

			if tc.wantError && err == nil {
				t.Fatalf("expected error but got nil")
			}
			if !tc.wantError && err != nil {
				t.Fatalf("unexpected error: %v", err)
			}

			if tc.name == "global api flag" && apiAddr != "http://1.2.3.4:9090" {
				t.Fatalf("api flag not applied, got %s", apiAddr)
			}
		})
	}
}
