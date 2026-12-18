package agent

import (
	"errors"
	"flag"
	"io"
	"strings"
	"testing"
	"time"
)

func env(m map[string]string) func(string) string {
	return func(k string) string { return m[k] }
}

func TestLoadConfigDefaults(t *testing.T) {
	cfg, err := LoadConfig(nil, env(nil), io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	want := Config{ClientID: defaultClientID, ServerAddr: defaultServerAddr, Interval: defaultInterval, LogLevel: "info"}
	if cfg != want {
		t.Fatalf("got %+v, want %+v", cfg, want)
	}
}

func TestLoadConfigEnv(t *testing.T) {
	cfg, err := LoadConfig(nil, env(map[string]string{
		"GRPC_SERVER_ADDR": "10.0.0.1:31099",
		"AGENT_CLIENT_ID":  "vm-1",
		"AGENT_INTERVAL":   "1ms",
		"LOG_LEVEL":        "debug",
	}), io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	want := Config{ClientID: "vm-1", ServerAddr: "10.0.0.1:31099", Interval: time.Millisecond, LogLevel: "debug"}
	if cfg != want {
		t.Fatalf("got %+v, want %+v", cfg, want)
	}
}

func TestLoadConfigFlagsBeatEnv(t *testing.T) {
	cfg, err := LoadConfig(
		[]string{"-server", "192.168.1.60:31099", "-id", "flag-id", "-interval", "0", "-log-level", "warn"},
		env(map[string]string{"GRPC_SERVER_ADDR": "env:1", "AGENT_CLIENT_ID": "env-id", "AGENT_INTERVAL": "5ms", "LOG_LEVEL": "debug"}),
		io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	want := Config{ClientID: "flag-id", ServerAddr: "192.168.1.60:31099", Interval: 0, LogLevel: "warn"}
	if cfg != want {
		t.Fatalf("got %+v, want %+v", cfg, want)
	}
}

func TestLoadConfigLegacySleepEnv(t *testing.T) {
	cfg, err := LoadConfig(nil, env(map[string]string{"AGENT_SLEEP": "2ms"}), io.Discard)
	if err != nil || cfg.Interval != 2*time.Millisecond {
		t.Fatalf("AGENT_SLEEP: got %v, %v", cfg.Interval, err)
	}
	cfg, err = LoadConfig(nil, env(map[string]string{"AGENT_SLEEP": "2ms", "AGENT_INTERVAL": "3ms"}), io.Discard)
	if err != nil || cfg.Interval != 3*time.Millisecond {
		t.Fatalf("AGENT_INTERVAL should win over AGENT_SLEEP: got %v, %v", cfg.Interval, err)
	}
}

func TestLoadConfigErrors(t *testing.T) {
	for _, tc := range []struct {
		name string
		args []string
		env  map[string]string
	}{
		{"bad interval flag", []string{"-interval", "fast"}, nil},
		{"negative interval", []string{"-interval", "-1ms"}, nil},
		{"bad interval env", nil, map[string]string{"AGENT_INTERVAL": "10"}},
		{"unknown flag", []string{"-port", "1"}, nil},
		{"stray argument", []string{"192.168.1.60:31099"}, nil},
	} {
		if _, err := LoadConfig(tc.args, env(tc.env), io.Discard); err == nil {
			t.Errorf("%s: expected an error", tc.name)
		}
	}
}

func TestLoadConfigHelp(t *testing.T) {
	var out strings.Builder
	_, err := LoadConfig([]string{"-h"}, env(nil), &out)
	if !errors.Is(err, flag.ErrHelp) {
		t.Fatalf("got %v, want flag.ErrHelp", err)
	}
	for _, s := range []string{"-server", "-id", "-interval", "-log-level", "GRPC_SERVER_ADDR"} {
		if !strings.Contains(out.String(), s) {
			t.Errorf("help text missing %q:\n%s", s, out.String())
		}
	}
}
