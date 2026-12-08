package system

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/meshery/meshery/mesheryctl/internal/cli/root/config"
	"github.com/meshery/meshery/mesheryctl/pkg/utils"
)

type contextKey struct{}

func TestHealthCheckerCtx(t *testing.T) {
	t.Run("falls back to context.Background when no context is supplied", func(t *testing.T) {
		for name, hc := range map[string]*HealthChecker{
			"nil options":     {},
			"nil Context":     {Options: &HealthCheckOptions{}},
			"options present": {Options: &HealthCheckOptions{PrintLogs: true}},
		} {
			if got := hc.ctx(); got != context.Background() {
				t.Errorf("%s: ctx() = %v, want context.Background()", name, got)
			}
		}
	})

	t.Run("returns the supplied context", func(t *testing.T) {
		want := context.WithValue(context.Background(), contextKey{}, "cmd")
		hc := &HealthChecker{Options: &HealthCheckOptions{Context: want}}
		if got := hc.ctx(); got != want {
			t.Errorf("ctx() = %v, want the context from HealthCheckOptions", got)
		}
	})
}

// The Kubernetes API check listed pods with context.TODO(), so a cancelled or
// timed-out command could not abort the request and system check hung for as
// long as the API server did. The check must now honour the command context.
func TestRunKubernetesAPIHealthCheck_HonoursCancelledContext(t *testing.T) {
	utils.SetupMeshkitLoggerTesting(t, false)

	release := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		// Never answer: hold the request until the client gives up or the
		// test ends.
		select {
		case <-r.Context().Done():
		case <-release:
		}
	}))
	// Close release first so a held handler returns before server.Close
	// waits on it.
	t.Cleanup(server.Close)
	t.Cleanup(func() { close(release) })

	kubeconfig := filepath.Join(t.TempDir(), "kubeconfig")
	contents := fmt.Sprintf(`apiVersion: v1
kind: Config
clusters:
- name: hanging
  cluster:
    server: %s
contexts:
- name: hanging
  context:
    cluster: hanging
    user: hanging
current-context: hanging
users:
- name: hanging
  user:
    token: test
`, server.URL)
	if err := os.WriteFile(kubeconfig, []byte(contents), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("KUBECONFIG", kubeconfig)

	previousFailure := failure
	t.Cleanup(func() { failure = previousFailure })

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	hc := &HealthChecker{
		Options: &HealthCheckOptions{Context: ctx},
		context: &config.Context{Platform: platformKubernetes},
		mctlCfg: &config.MesheryCtlConfig{CurrentContext: "test"},
	}

	done := make(chan error, 1)
	go func() { done <- hc.runKubernetesAPIHealthCheck() }()

	select {
	case err := <-done:
		if err == nil {
			t.Fatal("querying the Kubernetes API with a cancelled context must fail")
		}
		if !strings.Contains(err.Error(), context.Canceled.Error()) {
			t.Errorf("error = %q, want it to report %q", err, context.Canceled)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the Kubernetes API check ignored the cancelled context and kept waiting on the API server")
	}
}
