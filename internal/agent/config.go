package agent

import (
	"flag"
	"fmt"
	"io"
	"time"
)

// Defaults. The interval matches the pause the agent always used before it
// became configurable, so the default load is unchanged.
const (
	defaultClientID   = "vm-pve-host"
	defaultServerAddr = "127.0.0.1:50099"
	defaultInterval   = 200 * time.Microsecond
)

// Config holds the agent's settings.
type Config struct {
	ClientID   string
	ServerAddr string
	Interval   time.Duration // pause between pushes; 0 = as fast as possible
	LogLevel   string
}

// LoadConfig reads settings from command-line flags and environment
// variables. A flag given on the command line wins over the environment
// variable, which wins over the default.
func LoadConfig(args []string, getenv func(string) string, usageOut io.Writer) (Config, error) {
	fs := flag.NewFlagSet("grpc-agent", flag.ContinueOnError)
	fs.SetOutput(usageOut)
	server := fs.String("server", "", "orchestrator gRPC address host:port (env GRPC_SERVER_ADDR, default "+defaultServerAddr+")")
	id := fs.String("id", "", "client ID written with every record (env AGENT_CLIENT_ID, default "+defaultClientID+")")
	interval := fs.String("interval", "", "pause between pushes, e.g. 1ms, 200us, 0 for no pause (env AGENT_INTERVAL, default "+defaultInterval.String()+")")
	logLevel := fs.String("log-level", "", "debug, info, warn or error (env LOG_LEVEL, default info)")
	fs.Usage = func() {
		fmt.Fprintf(fs.Output(), "Usage: grpc-agent [flags]\n\nPushes this host's CPU/memory usage to the orchestrator over gRPC until stopped (Ctrl+C).\n\nFlags:\n")
		fs.PrintDefaults()
	}
	if err := fs.Parse(args); err != nil {
		return Config{}, err
	}
	if fs.NArg() > 0 {
		return Config{}, fmt.Errorf("unexpected arguments: %v", fs.Args())
	}

	pick := func(flagVal, envName, def string) string {
		if flagVal != "" {
			return flagVal
		}
		if v := getenv(envName); v != "" {
			return v
		}
		return def
	}

	cfg := Config{
		ClientID:   pick(*id, "AGENT_CLIENT_ID", defaultClientID),
		ServerAddr: pick(*server, "GRPC_SERVER_ADDR", defaultServerAddr),
		LogLevel:   pick(*logLevel, "LOG_LEVEL", "info"),
	}
	// AGENT_SLEEP is the old name of AGENT_INTERVAL; it never took effect
	// before, but accept it so existing scripts keep working.
	raw := pick(*interval, "AGENT_INTERVAL", pick("", "AGENT_SLEEP", defaultInterval.String()))
	d, err := time.ParseDuration(raw)
	if err != nil || d < 0 {
		return Config{}, fmt.Errorf("invalid interval %q: use a duration such as 1ms, 200us or 0", raw)
	}
	cfg.Interval = d
	return cfg, nil
}
