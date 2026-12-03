package main

import (
	"context"
	"flag"
	"fmt"
	"io/internal/observability"
	"io/internal/storage"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	metricspb "io/internal/api"

	"google.golang.org/grpc"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/credentials/insecure"
)

// ----- flags ---------------------------------------------------------
var (
	agentSleep    = flag.Duration("sleep", 1*time.Millisecond, "time to sleep between metric pushes (e.g. 200ms, 500us)")
	agentEnvSleep = func() time.Duration {
		if v := os.Getenv("AGENT_SLEEP"); v != "" {
			if d, err := time.ParseDuration(v); err == nil {
				return d
			}
		}
		return *agentSleep
	}()
)

// ---------------------------------------------------------------------

type Agent struct {
	clientID   string
	serverAddr string
	conn       *grpc.ClientConn
}

func NewAgent(id, addr string) *Agent {
	return &Agent{
		clientID:   id,
		serverAddr: addr,
	}
}

func (a *Agent) CollectMetrics() storage.LogEntry {
	cpu := a.readCPU()
	mem := a.readMem()
	return storage.LogEntry{
		ClientID:  a.clientID,
		TimeStamp: time.Now().Unix(),
		Level:     "INFO",
		Message:   fmt.Sprintf("CPU: %.2f%%, MEM: %.2f%%", cpu, mem),
	}
}

func (a *Agent) readCPU() float64 {
	data, err := os.ReadFile("/proc/stat")
	if err != nil {
		return 0.0
	}
	lines := strings.Split(string(data), "\n")
	if len(lines) < 1 {
		return 0.0
	}
	fields := strings.Fields(lines[0])
	if len(fields) < 5 {
		return 0.0
	}
	user, _ := strconv.ParseFloat(fields[1], 64)
	nice, _ := strconv.ParseFloat(fields[2], 64)
	system, _ := strconv.ParseFloat(fields[3], 64)
	idle, _ := strconv.ParseFloat(fields[4], 64)
	total := user + nice + system + idle
	if total == 0 {
		return 0.0
	}
	return ((total - idle) / total) * 100
}

func (a *Agent) readMem() float64 {
	data, err := os.ReadFile("/proc/meminfo")
	if err != nil {
		return 0.0
	}
	var total, free float64
	lines := strings.Split(string(data), "\n")
	for _, line := range lines {
		if strings.HasPrefix(line, "MemTotal:") {
			fields := strings.Fields(line)
			if len(fields) >= 2 {
				total, _ = strconv.ParseFloat(fields[1], 64)
			}
		} else if strings.HasPrefix(line, "MemAvailable:") {
			fields := strings.Fields(line)
			if len(fields) >= 2 {
				free, _ = strconv.ParseFloat(fields[1], 64)
			}
		}
	}
	if total == 0 {
		return 0.0
	}
	return ((total - free) / total) * 100
}

// sleepCtx waits for d or until ctx is done; it reports whether ctx is still live.
func sleepCtx(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case <-ctx.Done():
		return false
	}
}

func (a *Agent) Run(ctx context.Context) {
	log := slog.Default().With("server", a.serverAddr)
	for ctx.Err() == nil {
		log.Info("probing server")

		if err := a.testRawTCP(); err != nil {
			log.Error("tcp probe failed: server not accepting connections", "error", err.Error(), "retry_in", "5s")
			sleepCtx(ctx, 5*time.Second)
			continue
		}
		log.Debug("tcp probe succeeded")

		conn, err := grpc.NewClient(
			a.serverAddr,
			grpc.WithTransportCredentials(insecure.NewCredentials()),
		)

		if err != nil {
			log.Error("grpc client creation failed", "error", err.Error(), "retry_in", "5s")
			sleepCtx(ctx, 5*time.Second)
			continue
		}
		a.conn = conn

		//Explicitly initiate the connection
		a.conn.Connect()

		if err := a.waitForReady(5 * time.Second); err != nil {
			log.Error("grpc handshake failed: tcp open but http2/grpc not ready", "error", err.Error(), "retry_in", "5s")
			a.conn.Close()
			sleepCtx(ctx, 5*time.Second)
			continue
		}

		log.Info("grpc connection established")

		var pushed int64
		for ctx.Err() == nil {
			metric := a.CollectMetrics()
			if err := a.realGrpcInvoke(metric); err != nil {
				log.Error("push failed, reconnecting", "error", err.Error(), "pushed_on_connection", pushed)
				break
			}
			pushed++
			log.Debug("push succeeded", "message", metric.Message)
			time.Sleep(200 * time.Microsecond)
		}
		a.conn.Close()
	}
	log.Info("agent stopped")
}

func (a *Agent) testRawTCP() error {
	conn, err := net.DialTimeout("tcp", a.serverAddr, 3*time.Second)
	if err != nil {
		return err
	}
	defer conn.Close()

	_, err = conn.Write([]byte("PING"))
	return err
}

func (a *Agent) waitForReady(timeout time.Duration) error {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	for {
		state := a.conn.GetState()
		if state == connectivity.Ready {
			return nil
		}
		if state == connectivity.TransientFailure {
			return fmt.Errorf("connection transient failure")
		}
		if !a.conn.WaitForStateChange(ctx, state) {
			return fmt.Errorf("timeout waiting for ready state")
		}
	}
}

func (a *Agent) realGrpcInvoke(entry storage.LogEntry) error {
	ctx, cancel := context.WithTimeout(
		context.Background(),
		2*time.Second,
	)
	defer cancel()

	// Convert the internal storage model into the Protobuf request.
	req := &metricspb.MetricRequest{
		ClientId:  entry.ClientID,
		Timestamp: time.Now().Unix(),
		Level:     entry.Level,
		Message:   entry.Message,
		Payload:   map[string]string{},
	}

	client := metricspb.NewMetricsServiceClient(a.conn)

	reply, err := client.UploadMetric(ctx, req)
	if err != nil {
		return fmt.Errorf("UploadMetric RPC failed: %w", err)
	}

	// Do not treat a negative application response as success.
	if !reply.GetSuccess() {
		return fmt.Errorf(
			"server rejected metric: %s",
			reply.GetErrorMessage(),
		)
	}

	return nil
}

func main() {
	// clientID := "vm-pve-host"
	// serverAddr := "192.168.1.53:50099"

	// agent := NewAgent(clientID, serverAddr)
	// agent.Run()

	clientID := os.Getenv("AGENT_CLIENT_ID")
	if clientID == "" {
		clientID = "vm-pve-host"
	}

	serverAddr := os.Getenv("GRPC_SERVER_ADDR")
	if serverAddr == "" {
		serverAddr = "127.0.0.1:50099"
	}

	slog.SetDefault(observability.NewLogger(os.Stdout, os.Getenv("LOG_LEVEL"), "agent").With("client_id", clientID))
	slog.Info("starting agent", "server", serverAddr)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	agent := NewAgent(clientID, serverAddr)
	agent.Run(ctx)
}
