package system

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/meshery/meshery/mesheryctl/pkg/utils"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func testPod(name string, phase corev1.PodPhase, containers int, statuses ...corev1.ContainerStatus) corev1.Pod {
	pod := corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: utils.MesheryNamespace},
		Status:     corev1.PodStatus{Phase: phase, ContainerStatuses: statuses},
	}
	for i := 0; i < containers; i++ {
		pod.Spec.Containers = append(pod.Spec.Containers, corev1.Container{Name: fmt.Sprintf("c%d", i)})
	}
	return pod
}

func readyContainer() corev1.ContainerStatus {
	return corev1.ContainerStatus{Ready: true, State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}}
}

func waitingContainer(reason string) corev1.ContainerStatus {
	return corev1.ContainerStatus{State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: reason}}}
}

func terminatedContainer(reason string) corev1.ContainerStatus {
	return corev1.ContainerStatus{State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{Reason: reason}}}
}

func TestPodNotRunningReason(t *testing.T) {
	cases := []struct {
		name string
		pod  corev1.Pod
		want string
	}{
		{
			name: "running with every container ready",
			pod:  testPod("meshery-operator-84945fd54c-45cck", corev1.PodRunning, 2, readyContainer(), readyContainer()),
			want: "",
		},
		{
			// A crash-looping container leaves the pod in the Running phase.
			name: "running phase but crash-looping",
			pod:  testPod("meshery-operator-84945fd54c-45cck", corev1.PodRunning, 1, waitingContainer("CrashLoopBackOff")),
			want: "CrashLoopBackOff",
		},
		{
			name: "pending on an image pull",
			pod:  testPod("meshery-meshsync-c4b96d647-kl5l6", corev1.PodPending, 1, waitingContainer("ImagePullBackOff")),
			want: "ImagePullBackOff",
		},
		{
			name: "pending before any container status",
			pod:  testPod("meshery-nats-0", corev1.PodPending, 1),
			want: "Pending",
		},
		{
			name: "running but not yet ready",
			pod:  testPod("meshery-nats-0", corev1.PodRunning, 2, readyContainer(), corev1.ContainerStatus{}),
			want: "1/2 containers ready",
		},
		{
			name: "failed with a terminated container",
			pod:  testPod("meshery-operator-84945fd54c-45cck", corev1.PodFailed, 1, terminatedContainer("Error")),
			want: "Error",
		},
		{
			name: "no phase reported",
			pod:  testPod("meshery-operator-84945fd54c-45cck", "", 1),
			want: "Unknown",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := podNotRunningReason(tc.pod); got != tc.want {
				t.Errorf("podNotRunningReason() = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestOperatorComponentState(t *testing.T) {
	t.Run("no pod keeps the original message", func(t *testing.T) {
		var s operatorComponentState
		if s.running {
			t.Fatal("a component with no pod must not be running")
		}
		if got, want := s.notRunningMessage("Meshsync"), "!! Meshsync is not running"; got != want {
			t.Errorf("message = %q, want %q", got, want)
		}
	})

	t.Run("a pod that is not running is named with its state", func(t *testing.T) {
		var s operatorComponentState
		s.observe(testPod("meshery-operator-84945fd54c-45cck", corev1.PodRunning, 1, waitingContainer("CrashLoopBackOff")))
		if s.running {
			t.Fatal("a crash-looping operator must not be reported as running")
		}
		want := "!! Meshery Operator is not running (meshery-operator-84945fd54c-45cck: CrashLoopBackOff)"
		if got := s.notRunningMessage("Meshery Operator"); got != want {
			t.Errorf("message = %q, want %q", got, want)
		}
	})

	t.Run("one running pod is enough during a rollout", func(t *testing.T) {
		for _, order := range [][]corev1.Pod{
			{
				testPod("meshery-operator-old-aaaaa", corev1.PodRunning, 1, waitingContainer("CrashLoopBackOff")),
				testPod("meshery-operator-new-bbbbb", corev1.PodRunning, 1, readyContainer()),
			},
			{
				testPod("meshery-operator-new-bbbbb", corev1.PodRunning, 1, readyContainer()),
				testPod("meshery-operator-old-aaaaa", corev1.PodRunning, 1, waitingContainer("CrashLoopBackOff")),
			},
		} {
			var s operatorComponentState
			for _, pod := range order {
				s.observe(pod)
			}
			if !s.running {
				t.Errorf("observing %s then %s: want running", order[0].Name, order[1].Name)
			}
		}
	})
}

// fakeKubeAPI serves a pod list for the meshery namespace and answers every
// other request (the Broker CR lookup) with 404, and points KUBECONFIG at it.
func fakeKubeAPI(t *testing.T, pods ...corev1.Pod) {
	t.Helper()
	list := corev1.PodList{TypeMeta: metav1.TypeMeta{Kind: "PodList", APIVersion: "v1"}, Items: pods}
	body, err := json.Marshal(list)
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path == "/api/v1/namespaces/"+utils.MesheryNamespace+"/pods" {
			_, _ = w.Write(body)
			return
		}
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write([]byte(`{"kind":"Status","apiVersion":"v1","status":"Failure","reason":"NotFound","code":404}`))
	}))
	t.Cleanup(server.Close)

	kubeconfig := filepath.Join(t.TempDir(), "kubeconfig")
	contents := fmt.Sprintf(`apiVersion: v1
kind: Config
clusters:
- name: fake
  cluster:
    server: %s
contexts:
- name: fake
  context:
    cluster: fake
    user: fake
current-context: fake
users:
- name: fake
  user:
    token: test
`, server.URL)
	if err := os.WriteFile(kubeconfig, []byte(contents), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("KUBECONFIG", kubeconfig)
}

// `mesheryctl system check --operator` reported every component whose pod
// merely existed as running, so a crash-looping Operator, a Pending MeshSync or
// an image-pull-failing Broker all printed "✓ ... is running".
func TestRunOperatorHealthChecks_ReportsPodState(t *testing.T) {
	t.Run("crash-looping operator fails the check", func(t *testing.T) {
		utils.SetupMeshkitLoggerTesting(t, false)
		fakeKubeAPI(t,
			testPod("meshery-operator-84945fd54c-45cck", corev1.PodRunning, 1, waitingContainer("CrashLoopBackOff")),
			testPod("meshery-meshsync-c4b96d647-kl5l6", corev1.PodRunning, 1, readyContainer()),
			testPod("meshery-nats-0", corev1.PodRunning, 1, readyContainer()),
		)

		hc := &HealthChecker{Options: &HealthCheckOptions{PrintLogs: true}}
		err := hc.runOperatorHealthChecks()
		if err == nil {
			t.Fatal("a crash-looping Meshery Operator must fail the operator check")
		}
		if !strings.Contains(err.Error(), "meshery-operator-84945fd54c-45cck: CrashLoopBackOff") {
			t.Errorf("error = %q, want it to name the pod and its CrashLoopBackOff state", err)
		}
	})

	t.Run("meshsync and broker that are not running are reported", func(t *testing.T) {
		out := utils.SetupMeshkitLoggerTesting(t, false)
		fakeKubeAPI(t,
			testPod("meshery-operator-84945fd54c-45cck", corev1.PodRunning, 1, readyContainer()),
			testPod("meshery-meshsync-c4b96d647-kl5l6", corev1.PodPending, 1, waitingContainer("ImagePullBackOff")),
			testPod("meshery-nats-0", corev1.PodPending, 1),
		)

		hc := &HealthChecker{Options: &HealthCheckOptions{PrintLogs: true}}
		if err := hc.runOperatorHealthChecks(); err != nil {
			t.Fatalf("runOperatorHealthChecks() error = %v", err)
		}
		logs := out.String()
		for _, want := range []string{
			"✓ Meshery Operator is running",
			"!! Meshsync is not running (meshery-meshsync-c4b96d647-kl5l6: ImagePullBackOff)",
			"!! Meshery Broker is not running (meshery-nats-0: Pending)",
		} {
			if !strings.Contains(logs, want) {
				t.Errorf("output does not contain %q:\n%s", want, logs)
			}
		}
		for _, unwanted := range []string{"✓ Meshsync is running", "✓ Meshery Broker is running"} {
			if strings.Contains(logs, unwanted) {
				t.Errorf("output must not contain %q:\n%s", unwanted, logs)
			}
		}
	})

	t.Run("running components still pass", func(t *testing.T) {
		out := utils.SetupMeshkitLoggerTesting(t, false)
		fakeKubeAPI(t,
			testPod("meshery-operator-84945fd54c-45cck", corev1.PodRunning, 2, readyContainer(), readyContainer()),
			testPod("meshery-meshsync-c4b96d647-kl5l6", corev1.PodRunning, 1, readyContainer()),
			testPod("meshery-nats-0", corev1.PodRunning, 1, readyContainer()),
		)

		hc := &HealthChecker{Options: &HealthCheckOptions{PrintLogs: true}}
		if err := hc.runOperatorHealthChecks(); err != nil {
			t.Fatalf("runOperatorHealthChecks() error = %v", err)
		}
		logs := out.String()
		for _, want := range []string{"✓ Meshery Operator is running", "✓ Meshsync is running", "✓ Meshery Broker is running"} {
			if !strings.Contains(logs, want) {
				t.Errorf("output does not contain %q:\n%s", want, logs)
			}
		}
	})
}
