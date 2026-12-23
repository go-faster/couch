//go:build integration

package e2e

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func command(ctx context.Context, args ...string) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, 40*time.Second)
	defer cancel()
	return result(exec.CommandContext(ctx, args[0], args[1:]...))
}

func result(cmd *exec.Cmd) (string, error) {
	var out, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &stderr
	if err := cmd.Run(); err != nil {
		return "", fmt.Errorf("%s: %w\n%s%s", cmd, err, out.String(), stderr.String())
	}
	return strings.TrimSpace(out.String()), nil
}

func mustCommand(t *testing.T, args ...string) string {
	t.Helper()
	out, err := command(t.Context(), args...)
	require.NoError(t, err)
	return out
}

func nodeCommand(ctx context.Context, node string, args ...string) (string, error) {
	return command(ctx, append([]string{"docker", "exec", node}, args...)...)
}

func mustNode(t *testing.T, node string, args ...string) string {
	t.Helper()
	out, err := nodeCommand(t.Context(), node, args...)
	require.NoError(t, err)
	return out
}

func cleanupCommand(t *testing.T, args ...string) {
	t.Helper()
	t.Cleanup(func() {
		_, err := command(context.Background(), args...)
		require.NoError(t, err)
	})
}

func waitFor(t *testing.T, timeout time.Duration, name string, check func(context.Context) (bool, error)) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), timeout)
	defer cancel()
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		ok, err := check(ctx)
		if ok && err == nil {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("wait for %s: %v (last error: %v)", name, ctx.Err(), err)
		case <-ticker.C:
		}
	}
}

func envDefault(name, fallback string) string {
	if value := os.Getenv(name); value != "" {
		return value
	}
	return fallback
}

type nodeProcess struct {
	node    string
	pidFile string
	cmd     *exec.Cmd
	done    chan struct{}
}

func startNodeProcess(t *testing.T, labDir, node, dir, name string, args ...string) *nodeProcess {
	t.Helper()
	logPath := filepath.Join(labDir, filepath.Base(dir)+"-"+node+"-"+name+".log")
	log, err := os.Create(logPath)
	require.NoError(t, err)
	p := &nodeProcess{node: node, pidFile: dir + "/" + name + ".pid", done: make(chan struct{})}
	wrapper := []string{"exec", node, "sh", "-ec", `echo "$$" > "$1"; shift; exec "$@"`, "couch-e2e", p.pidFile}
	p.cmd = exec.Command("docker", append(wrapper, args...)...)
	p.cmd.Stdout, p.cmd.Stderr = log, log
	if err := p.cmd.Start(); err != nil {
		_ = log.Close()
		require.NoError(t, err)
	}
	go func() {
		_ = p.cmd.Wait()
		_ = log.Close()
		close(p.done)
	}()
	t.Cleanup(func() { require.NoError(t, p.stop("TERM")) })
	return p
}

func (p *nodeProcess) stop(signal string) error {
	select {
	case <-p.done:
		return nil
	default:
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_, err := nodeCommand(ctx, p.node, "sh", "-ec",
		`if test -f "$1"; then kill "-$2" "$(cat "$1")" 2>/dev/null || true; fi`,
		"couch-e2e", p.pidFile, signal)
	if err != nil {
		return err
	}
	select {
	case <-p.done:
		return nil
	case <-ctx.Done():
		_, err := nodeCommand(context.Background(), p.node, "sh", "-ec",
			`if test -f "$1"; then kill -KILL "$(cat "$1")" 2>/dev/null || true; fi`, "couch-e2e", p.pidFile)
		return fmt.Errorf("stop %s on %s: %w, cleanup: %v", p.pidFile, p.node, ctx.Err(), err)
	}
}

func logFailure(t *testing.T, dir string) {
	t.Helper()
	if !t.Failed() {
		return
	}
	logs, _ := filepath.Glob(filepath.Join(dir, "*.log"))
	for _, path := range logs {
		data, err := os.ReadFile(path)
		if err == nil {
			t.Logf("%s:\n%s", filepath.Base(path), data[max(len(data)-2000, 0):])
		}
	}
}
