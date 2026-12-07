package console

import (
	"net/http"
	"net/http/httptest"
	"os/exec"
	"strings"
	"testing"

	actionsv1alpha1 "github.com/kelos-dev/open-actions/api/v1alpha1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestRunnersPage(t *testing.T) {
	h := newTestHandler(t, false)
	get := func(path string) string {
		t.Helper()
		response := httptest.NewRecorder()
		h.ServeHTTP(response, httptest.NewRequest(http.MethodGet, path, nil))
		if response.Code != http.StatusOK {
			t.Fatalf("GET %s returned %d: %s", path, response.Code, response.Body.String())
		}
		return response.Body.String()
	}
	if !strings.Contains(get("/"), `href="/runners">Runners</a>`) {
		t.Fatal("missing Runners link on the workflow runs page")
	}
	if !strings.Contains(get("/runners"), "No runners are configured.") {
		t.Fatal("missing empty state")
	}

	conditions := func(ready, busy metav1.ConditionStatus) []metav1.Condition {
		return []metav1.Condition{
			{Type: actionsv1alpha1.RunnerConditionReady, Status: ready, ObservedGeneration: 2},
			{Type: actionsv1alpha1.RunnerConditionBusy, Status: busy, ObservedGeneration: 2},
		}
	}
	stale := conditions(metav1.ConditionTrue, metav1.ConditionUnknown)
	stale[0].ObservedGeneration = 1
	runners := []struct {
		namespace, name  string
		conditions       []metav1.Condition
		job              string
		health, capacity string
	}{
		{"alpha", "linux", conditions(metav1.ConditionTrue, metav1.ConditionFalse), "", "Ready", "Idle"},
		{"alpha", "mac", conditions(metav1.ConditionFalse, metav1.ConditionTrue), "build-42", "Not ready", "Busy"},
		{"beta", "linux", nil, "", "Unknown", "Unknown"},
		{"beta", "mac", stale, "", "Unknown", "Unknown"},
	}
	for i := len(runners) - 1; i >= 0; i-- {
		r := runners[i]
		runner := &actionsv1alpha1.Runner{
			ObjectMeta: metav1.ObjectMeta{Name: r.name, Namespace: r.namespace, Generation: 2},
			Spec:       actionsv1alpha1.RunnerSpec{ProjectRef: corev1.LocalObjectReference{Name: "ci"}},
			Status:     actionsv1alpha1.RunnerStatus{Conditions: r.conditions},
		}
		if r.job != "" {
			runner.Status.WorkflowJobRef = &corev1.LocalObjectReference{Name: r.job}
		}
		if err := h.client.Create(t.Context(), runner); err != nil {
			t.Fatal(err)
		}
	}
	rows := strings.Split(get("/runners"), "<tr ")[1:]
	if len(rows) != len(runners) {
		t.Fatalf("got %d runner rows, want %d", len(rows), len(runners))
	}
	for i, r := range runners {
		row, _, _ := strings.Cut(rows[i], "</tr>")
		row = strings.Join(strings.Fields(row), " ")
		job := r.job
		if job == "" {
			job = "—"
		}
		for _, want := range []string{
			`data-search="` + r.namespace + "/" + r.name + " " + r.namespace + `/ci"`,
			`data-project="` + r.namespace + `/ci"`,
			`<th scope="row">` + r.name + "<small>" + r.namespace + "</small></th>",
			`href="/projects/` + r.namespace + `/ci">ci</a>`,
			`<td class="health" data-status="` + r.health + `">` + r.health + `</td> <td class="capacity" data-status="` + r.capacity + `">` + r.capacity + "</td>",
			"<td>" + job + "</td>",
		} {
			if !strings.Contains(row, want) {
				t.Errorf("runner row %d missing %q: %s", i, want, row)
			}
		}
	}
}

func TestRunnerListRefresh(t *testing.T) {
	node, err := exec.LookPath("node")
	if err != nil {
		t.Skip("node is not installed")
	}
	h := newTestHandler(t, false)
	response := httptest.NewRecorder()
	h.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/runners", nil))
	command := exec.Command(node, "testdata/runner_refresh.cjs")
	command.Stdin = response.Body
	if output, err := command.CombinedOutput(); err != nil {
		t.Fatalf("runner list refresh: %v\n%s", err, output)
	}
}
