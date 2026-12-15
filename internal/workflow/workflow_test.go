package workflow

import (
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	workflowexpression "github.com/kelos-dev/open-actions/internal/expression"
)

const minimalJob = "jobs:\n  build:\n    runs-on: ubuntu-latest\n    steps:\n      - run: make test\n"

func TestParsePermissionsPrecedence(t *testing.T) {
	for _, tt := range []struct {
		name       string
		workflow   string
		job        string
		want       Permissions
		configured bool
	}{
		{name: "default", want: Permissions{"contents": "read"}},
		{name: "workflow", workflow: "permissions:\n  contents: read\n  issues: write\n", want: Permissions{"contents": "read", "issues": "write"}, configured: true},
		{name: "job overrides workflow", workflow: "permissions:\n  contents: write\n  issues: read\n", job: "    permissions:\n      statuses: write\n", want: Permissions{"statuses": "write"}, configured: true},
		{name: "empty job", workflow: "permissions: write-all\n", job: "    permissions: {}\n", want: Permissions{}, configured: true},
		{name: "OIDC inherited", workflow: "permissions: {id-token: write}\n", want: Permissions{"id-token": "write"}, configured: true},
		{name: "OIDC disabled", workflow: "permissions: {id-token: write}\n", job: "    permissions: {id-token: none}\n", want: Permissions{}, configured: true},
		{name: "write all", workflow: "permissions: write-all\n", want: Permissions{"actions": "write", "checks": "write", "contents": "write", "id-token": "write", "issues": "write", "packages": "write", "pull-requests": "write", "statuses": "write"}, configured: true},
		{name: "read all", workflow: "permissions: read-all\n", want: Permissions{"actions": "read", "checks": "read", "contents": "read", "issues": "read", "packages": "read", "pull-requests": "read", "statuses": "read"}, configured: true},
		{name: "none omits permission", job: "    permissions:\n      contents: none\n      packages: write\n", want: Permissions{"packages": "write"}, configured: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			data := tt.workflow + "name: CI\non: push\njobs:\n  build:\n    runs-on: ubuntu-latest\n" + tt.job + "    steps:\n      - run: true\n"
			definition, err := Parse([]byte(data))
			if err != nil {
				t.Fatal(err)
			}
			jobPermissions := definition.Jobs["build"].Permissions
			if tt.configured && definition.Permissions == nil && jobPermissions == nil {
				t.Fatal("configured permissions were lost")
			}
			got := EffectivePermissions(definition.Permissions, jobPermissions)
			if !maps.Equal(got, tt.want) {
				t.Fatalf("permissions = %#v, want %#v", got, tt.want)
			}
		})
	}
}

func TestParseRejectsInvalidPermissions(t *testing.T) {
	for _, permissions := range []string{
		"permissions: admin-all\n",
		"permissions: {id-token: read}\n",
		"permissions:\n  deployments: write\n",
		"permissions:\n  contents: admin\n",
		"permissions:\n  contents: read\n  contents: write\n",
	} {
		data := permissions + "name: CI\non: push\n" + minimalJob
		if _, err := Parse([]byte(data)); err == nil {
			t.Fatalf("Parse() accepted invalid permissions:\n%s", permissions)
		}
	}
}

func TestParseRemainingKelosTriggers(t *testing.T) {
	triggers := map[string]string{
		"workflow run":                "workflow_run:\n    workflows: [Release]\n    types: [completed]\n    branches: [main]",
		"workflow dispatch":           "workflow_dispatch:\n    inputs:\n      namespace:\n        description: Kubernetes namespace\n        required: false\n        default: ''",
		"issues":                      "issues:\n    types: [opened, edited, labeled, unlabeled]",
		"pull request target":         "pull_request_target:\n    types: [opened, synchronize, reopened]",
		"issue comment":               "issue_comment:\n    types: [created]",
		"pull request review comment": "pull_request_review_comment:\n    types: [created]",
		"pull request review":         "pull_request_review:\n    types: [submitted]",
		"schedule":                    "schedule:\n    - cron: '0 6 * * *'",
		"release":                     "release:\n    types: [published]",
		"workflow call":               "workflow_call:\n    inputs:\n      checkout-ref:\n        type: string\n        default: ''\n      persist-credentials:\n        type: boolean\n        default: true",
	}
	for name, trigger := range triggers {
		t.Run(name, func(t *testing.T) {
			if _, err := Parse([]byte("name: CI\non:\n  " + trigger + "\n" + minimalJob)); err != nil {
				t.Fatalf("Parse() rejected trigger used by kelos: %v", err)
			}
		})
	}
}

func TestMatchWorkflowRunFilters(t *testing.T) {
	definition, err := Parse([]byte("name: Deploy\non:\n  workflow_run:\n    workflows: [Release]\n    types: [completed]\n    branches: [main]\n" + minimalJob))
	if err != nil {
		t.Fatal(err)
	}
	if !Matches(definition.On, Event{Name: "workflow_run", Action: "completed", WorkflowName: "Release", BaseRef: "main"}) {
		t.Fatal("matching workflow_run event was rejected")
	}
	for _, event := range []Event{
		{Name: "workflow_run", Action: "requested", WorkflowName: "Release", BaseRef: "main"},
		{Name: "workflow_run", Action: "completed", WorkflowName: "CI", BaseRef: "main"},
		{Name: "workflow_run", Action: "completed", WorkflowName: "Release", BaseRef: "feature"},
	} {
		if Matches(definition.On, event) {
			t.Fatalf("workflow_run filters matched %#v", event)
		}
	}
}

func TestMatchPushBranchAndTagFilters(t *testing.T) {
	definition, err := Parse([]byte("name: Release\non:\n  push:\n    branches: [main]\n    tags: ['v*']\n" + minimalJob))
	if err != nil {
		t.Fatal(err)
	}
	for _, event := range []Event{
		{Name: "push", Ref: "refs/heads/main", RefName: "main"},
		{Name: "push", Ref: "refs/tags/v1.2.3", RefName: "v1.2.3"},
	} {
		if !Matches(definition.On, event) {
			t.Fatalf("matching push was rejected: %#v", event)
		}
	}
	for _, event := range []Event{
		{Name: "push", Ref: "refs/heads/feature", RefName: "feature"},
		{Name: "push", Ref: "refs/tags/canary", RefName: "canary"},
	} {
		if Matches(definition.On, event) {
			t.Fatalf("non-matching push was accepted: %#v", event)
		}
	}

	tagsOnly, err := Parse([]byte("name: Release\non:\n  push:\n    tags: ['v*']\n" + minimalJob))
	if err != nil {
		t.Fatal(err)
	}
	if Matches(tagsOnly.On, Event{Name: "push", Ref: "refs/heads/main", RefName: "main"}) {
		t.Fatal("tags-only push filter matched a branch")
	}
}

func TestMatchWorkflowDispatchResolvesInputs(t *testing.T) {
	definition, err := Parse([]byte("name: Manual\non:\n  workflow_dispatch:\n    inputs:\n      namespace:\n        required: true\n        type: string\n      dry-run:\n        type: boolean\n        default: false\n" + minimalJob))
	if err != nil {
		t.Fatal(err)
	}
	event, matched, err := Match(definition.On, Event{Name: "workflow_dispatch", Inputs: map[string]string{"namespace": "default"}})
	if err != nil || !matched {
		t.Fatalf("Match() = matched %v, error %v", matched, err)
	}
	if event.Inputs["namespace"] != "default" || event.Inputs["dry-run"] != "false" {
		t.Fatalf("resolved inputs = %#v", event.Inputs)
	}
	if event.InputValues["namespace"] != "default" || event.InputValues["dry-run"] != false {
		t.Fatalf("expression inputs = %#v", event.InputValues)
	}
	for _, inputs := range []map[string]string{
		{},
		{"namespace": "default", "unknown": "value"},
		{"namespace": "default", "dry-run": "not-a-boolean"},
		{"namespace": "default", "dry-run": "1"},
		{"namespace": "default", "dry-run": "TRUE"},
		{"namespace": strings.Repeat("界", maxInputValueLength+1)},
	} {
		if _, _, err := Match(definition.On, Event{Name: "workflow_dispatch", Inputs: inputs}); err == nil {
			t.Fatalf("Match() accepted inputs %#v", inputs)
		}
	}
}

func TestMatchWorkflowCallResolvesImplicitDefaults(t *testing.T) {
	definition, err := Parse([]byte("name: Reusable\non:\n  workflow_call:\n    inputs:\n      enabled:\n        type: boolean\n      retries:\n        type: number\n      label:\n        type: string\n" + minimalJob))
	if err != nil {
		t.Fatal(err)
	}
	event, matched, err := Match(definition.On, Event{Name: "workflow_call"})
	if err != nil || !matched {
		t.Fatalf("Match() = matched %v, error %v", matched, err)
	}
	want := map[string]string{"enabled": "false", "retries": "0", "label": ""}
	if !maps.Equal(event.Inputs, want) {
		t.Fatalf("resolved inputs = %#v, want %#v", event.Inputs, want)
	}
	if event.InputValues["enabled"] != false || event.InputValues["retries"] != float64(0) || event.InputValues["label"] != "" {
		t.Fatalf("expression inputs = %#v", event.InputValues)
	}
}

func TestParseRejectsCaseInsensitiveDuplicateInputNames(t *testing.T) {
	for _, eventName := range []string{"workflow_dispatch", "workflow_call"} {
		t.Run(eventName, func(t *testing.T) {
			workflowText := fmt.Sprintf("name: Inputs\non:\n  %s:\n    inputs:\n      Target:\n        type: string\n      target:\n        type: string\n%s", eventName, minimalJob)
			if _, err := Parse([]byte(workflowText)); err == nil {
				t.Fatal("Parse() accepted input names that differ only by case")
			}
		})
	}
}

func TestTypedInputLexicalForms(t *testing.T) {
	definition, err := Parse([]byte("name: Reusable\non:\n  workflow_call:\n    inputs:\n      enabled:\n        type: boolean\n      amount:\n        type: number\n" + minimalJob))
	if err != nil {
		t.Fatal(err)
	}
	if _, matched, err := Match(definition.On, Event{Name: "workflow_call", Inputs: map[string]string{"enabled": "true", "amount": "-1.5e+2"}}); err != nil || !matched {
		t.Fatalf("Match() rejected canonical typed inputs: matched %v, error %v", matched, err)
	}
	for _, inputs := range []map[string]string{
		{"enabled": "1"},
		{"enabled": "t"},
		{"enabled": "TRUE"},
		{"amount": "NaN"},
		{"amount": "Inf"},
		{"amount": "+1"},
		{"amount": ".5"},
		{"amount": "01"},
	} {
		if _, _, err := Match(definition.On, Event{Name: "workflow_call", Inputs: inputs}); err == nil {
			t.Fatalf("Match() accepted inputs %#v", inputs)
		}
	}
}

func TestInputPayloadBoundary(t *testing.T) {
	workflowText := "name: Manual\non:\n  workflow_dispatch:\n    inputs:\n      a:\n        type: string\n" + minimalJob
	definition, err := Parse([]byte(workflowText))
	if err != nil {
		t.Fatal(err)
	}
	if _, matched, err := Match(definition.On, Event{Name: "workflow_dispatch", Inputs: map[string]string{"a": strings.Repeat("x", maxInputPayloadLength-1)}}); err != nil || !matched {
		t.Fatalf("Match() rejected input payload at the maximum: matched %v, error %v", matched, err)
	}
	if _, _, err := Match(definition.On, Event{Name: "workflow_dispatch", Inputs: map[string]string{"a": strings.Repeat("x", maxInputPayloadLength)}}); err == nil {
		t.Fatal("Match() accepted input payload above the maximum")
	}

	atLimit := fmt.Sprintf("name: Manual\non:\n  workflow_dispatch:\n    inputs:\n      a:\n        type: string\n        default: '%s'\n%s", strings.Repeat("x", maxInputPayloadLength-1), minimalJob)
	if _, err := Parse([]byte(atLimit)); err != nil {
		t.Fatalf("Parse() rejected default input payload at the maximum: %v", err)
	}
	aboveLimit := fmt.Sprintf("name: Manual\non:\n  workflow_dispatch:\n    inputs:\n      a:\n        type: string\n        default: '%s'\n%s", strings.Repeat("x", maxInputPayloadLength), minimalJob)
	if _, err := Parse([]byte(aboveLimit)); err == nil {
		t.Fatal("Parse() accepted default input payload above the maximum")
	}
}

func TestParseAndMatchCron(t *testing.T) {
	schedule, err := ParseCron("0 6 * * *")
	if err != nil {
		t.Fatal(err)
	}
	if !ScheduleMatches(schedule, time.Date(2026, 8, 10, 6, 0, 30, 0, time.UTC)) {
		t.Fatal("schedule did not match its minute")
	}
	if ScheduleMatches(schedule, time.Date(2026, 8, 10, 6, 1, 0, 0, time.UTC)) {
		t.Fatal("schedule matched a different minute")
	}
	for _, expression := range []string{"", "* * * * *", "1,2 4 * * *", "@daily", "0 0 * *"} {
		if _, err := ParseCron(expression); err == nil {
			t.Fatalf("ParseCron() accepted %q", expression)
		}
	}
	_, err = ParseCron(strings.Repeat("é", maxCronLength-8) + " 0 0 0 0")
	if err == nil || strings.Contains(err.Error(), "1 to 256 characters") {
		t.Fatalf("maximum-length cron error = %v", err)
	}
	_, err = ParseCron(strings.Repeat("é", maxCronLength-7) + " 0 0 0 0")
	if err == nil || !strings.Contains(err.Error(), "1 to 256 characters") {
		t.Fatalf("oversized cron error = %v", err)
	}
}

func TestSupportsEventAction(t *testing.T) {
	for _, tt := range []struct {
		name      string
		eventName string
		action    string
		want      bool
	}{
		{name: "push", eventName: "push", want: true},
		{name: "issue opened", eventName: "issues", action: "opened", want: true},
		{name: "unknown issue activity", eventName: "issues", action: "future_activity"},
		{name: "push action", eventName: "push", action: "created"},
		{name: "unknown event", eventName: "future_event"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if got := SupportsEventAction(tt.eventName, tt.action); got != tt.want {
				t.Fatalf("SupportsEventAction(%q, %q) = %v, want %v", tt.eventName, tt.action, got, tt.want)
			}
		})
	}
}

func TestParseCIWorkflow(t *testing.T) {
	data, err := os.ReadFile("testdata/ci.yaml")
	if err != nil {
		t.Fatal(err)
	}
	definition, err := Parse(data)
	if err != nil {
		t.Fatalf("parse workflow: %v", err)
	}
	if len(definition.Jobs) != 3 {
		t.Fatalf("jobs = %d, want 3", len(definition.Jobs))
	}
	for _, id := range []string{"build", "verify", "test"} {
		if len(definition.Jobs[id].Steps) != 3 {
			t.Errorf("job %q steps = %d, want 3", id, len(definition.Jobs[id].Steps))
		}
	}
}

func TestParseAcceptsJobDependencyGraph(t *testing.T) {
	definition, err := Parse([]byte("name: CI\non: push\njobs:\n  build:\n    runs-on: ubuntu-latest\n    steps:\n      - run: make build\n  test:\n    needs: build\n    runs-on: ubuntu-latest\n    steps:\n      - run: make test\n  report:\n    needs: [build, test]\n    if: always() && needs.test.result == 'success'\n    runs-on: ubuntu-latest\n    steps:\n      - run: report\n"))
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(definition.Jobs["test"].Needs, StringList{"build"}) {
		t.Fatalf("test needs = %v", definition.Jobs["test"].Needs)
	}
	if !slices.Equal(definition.Jobs["report"].Needs, StringList{"build", "test"}) {
		t.Fatalf("report needs = %v", definition.Jobs["report"].Needs)
	}
	if definition.Jobs["report"].If == "" {
		t.Fatal("report condition was not retained")
	}
}

func TestParseRejectsInvalidJobDependencyGraph(t *testing.T) {
	for _, test := range []struct {
		name string
		data string
		want string
	}{
		{name: "missing", data: "  build:\n    needs: absent\n    runs-on: ubuntu-latest\n    steps:\n      - run: true\n", want: `needs missing job "absent"`},
		{name: "self", data: "  build:\n    needs: build\n    runs-on: ubuntu-latest\n    steps:\n      - run: true\n", want: "cannot need itself"},
		{name: "duplicate", data: "  build:\n    needs: [test, test]\n    runs-on: ubuntu-latest\n    steps:\n      - run: true\n  test:\n    runs-on: ubuntu-latest\n    steps:\n      - run: true\n", want: `repeats needed job "test"`},
		{name: "cycle", data: "  build:\n    needs: test\n    runs-on: ubuntu-latest\n    steps:\n      - run: true\n  test:\n    needs: report\n    runs-on: ubuntu-latest\n    steps:\n      - run: true\n  report:\n    needs: build\n    runs-on: ubuntu-latest\n    steps:\n      - run: true\n", want: "dependency cycle"},
	} {
		t.Run(test.name, func(t *testing.T) {
			data := "name: CI\non: push\njobs:\n" + test.data
			_, err := Parse([]byte(data))
			if err == nil || !strings.Contains(err.Error(), test.want) {
				t.Fatalf("error = %v, want %q", err, test.want)
			}
		})
	}
}

func TestEvaluateJobConditionAppliesDefaultSuccessGate(t *testing.T) {
	tests := []struct {
		name      string
		condition string
		status    workflowexpression.Status
		want      bool
	}{
		{name: "default success", status: workflowexpression.Status{Success: true}, want: true},
		{name: "default failure", status: workflowexpression.Status{Failure: true}},
		{name: "plain condition after failure", condition: "github.ref_name == 'main'", status: workflowexpression.Status{Failure: true}},
		{name: "always after failure", condition: "always()", status: workflowexpression.Status{Failure: true}, want: true},
		{name: "failure function", condition: "failure()", status: workflowexpression.Status{Failure: true}, want: true},
		{name: "cancelled function", condition: "cancelled()", status: workflowexpression.Status{Cancelled: true}, want: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got, err := EvaluateJobCondition("report", test.condition, workflowexpression.Context{
				Values: map[string]any{"github": map[string]any{"ref_name": "main"}, "needs": map[string]any{}},
				Status: &test.status,
			})
			if err != nil {
				t.Fatal(err)
			}
			if got != test.want {
				t.Fatalf("EvaluateJobCondition() = %t, want %t", got, test.want)
			}
		})
	}
}

func TestParseDogfoodCIWorkflow(t *testing.T) {
	data, err := os.ReadFile("../../.open-actions/workflows/ci.yaml")
	if err != nil {
		t.Fatal(err)
	}
	definition, err := Parse(data)
	if err != nil {
		t.Fatalf("parse dogfood workflow: %v", err)
	}
	if len(definition.Jobs) != 2 {
		t.Fatalf("jobs = %d, want 2", len(definition.Jobs))
	}
	for _, name := range []string{"confirm-first", "confirm-second"} {
		job, found := definition.Jobs[name]
		if !found {
			t.Fatalf("dogfood workflow does not define %s", name)
		}
		if len(job.Steps) != 1 || job.Steps[0].Run == "" {
			t.Fatalf("%s steps = %#v, want one command", name, job.Steps)
		}
	}
}

func TestParseRejectsTrailingYAMLDocument(t *testing.T) {
	data := []byte("name: CI\non: push\njobs:\n  build:\n    runs-on: linux\n    steps:\n      - run: true\n---\nname: ignored\n")
	if _, err := Parse(data); err == nil {
		t.Fatal("Parse() accepted a trailing YAML document")
	}
}

func TestMatches(t *testing.T) {
	data, err := os.ReadFile("testdata/ci.yaml")
	if err != nil {
		t.Fatal(err)
	}
	definition, err := Parse(data)
	if err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name  string
		event Event
		want  bool
	}{
		{name: "push main", event: Event{Name: "push", Ref: "refs/heads/main", RefName: "main"}, want: true},
		{name: "push branch", event: Event{Name: "push", Ref: "refs/heads/feature", RefName: "feature"}},
		{name: "push tag with branch name", event: Event{Name: "push", Ref: "refs/tags/main", RefName: "main"}},
		{name: "pull request", event: Event{Name: "pull_request", Action: "synchronize", BaseRef: "main"}, want: true},
		{name: "pull request action", event: Event{Name: "pull_request", Action: "closed", BaseRef: "main"}},
		{name: "merge group", event: Event{Name: "merge_group", Action: "checks_requested", BaseRef: "main"}, want: true},
		{name: "merge group destroyed", event: Event{Name: "merge_group", Action: "destroyed", BaseRef: "main"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := Matches(definition.On, tt.event); got != tt.want {
				t.Errorf("Matches() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestMatchesDefaultMergeGroupTypes(t *testing.T) {
	definition, err := Parse([]byte("name: CI\non: merge_group\njobs:\n  build:\n    runs-on: ubuntu-latest\n    steps:\n      - run: make test\n"))
	if err != nil {
		t.Fatal(err)
	}
	if !Matches(definition.On, Event{Name: "merge_group", Action: "checks_requested"}) {
		t.Error("default merge_group types did not match checks_requested")
	}
	if Matches(definition.On, Event{Name: "merge_group", Action: "destroyed"}) {
		t.Error("default merge_group types matched destroyed")
	}
}

func TestMatchesDefaultPullRequestTypes(t *testing.T) {
	definition, err := Parse([]byte("name: CI\non: pull_request\njobs:\n  build:\n    runs-on: ubuntu-latest\n    steps:\n      - run: make test\n"))
	if err != nil {
		t.Fatal(err)
	}
	for _, action := range []string{"opened", "synchronize", "reopened"} {
		if !Matches(definition.On, Event{Name: "pull_request", Action: action}) {
			t.Errorf("default pull_request types did not match %q", action)
		}
	}
	for _, action := range []string{"closed", "labeled"} {
		if Matches(definition.On, Event{Name: "pull_request", Action: action}) {
			t.Errorf("default pull_request types matched %q", action)
		}
	}
}

func TestMatchesExplicitPullRequestTypes(t *testing.T) {
	definition, err := Parse([]byte("name: CI\non:\n  pull_request:\n    types: [closed]\njobs:\n  build:\n    runs-on: ubuntu-latest\n    steps:\n      - run: make test\n"))
	if err != nil {
		t.Fatal(err)
	}
	if !Matches(definition.On, Event{Name: "pull_request", Action: "closed"}) {
		t.Error("explicit pull_request type did not match")
	}
	if Matches(definition.On, Event{Name: "pull_request", Action: "opened"}) {
		t.Error("explicit pull_request types used the default activity set")
	}
}

func TestParseRejectsEmptyPullRequestTypes(t *testing.T) {
	data := []byte("name: CI\non:\n  pull_request:\n    types: []\njobs:\n  build:\n    runs-on: ubuntu-latest\n    steps:\n      - run: make test\n")
	if _, err := Parse(data); err == nil {
		t.Fatal("Parse() accepted an empty pull_request activity filter")
	}
}

func TestParseRejectsEmptyBranchFilters(t *testing.T) {
	data := []byte("name: CI\non:\n  push:\n    branches: []\njobs:\n  build:\n    runs-on: ubuntu-latest\n    steps:\n      - run: make test\n")
	if _, err := Parse(data); err == nil {
		t.Fatal("Parse() accepted an empty branch filter")
	}
}

func TestParseRejectsConcurrencyWithoutGroup(t *testing.T) {
	for _, concurrency := range []string{"''", "{}", "{cancel-in-progress: true}"} {
		t.Run(concurrency, func(t *testing.T) {
			data := []byte("name: CI\non: push\nconcurrency: " + concurrency + "\njobs:\n  build:\n    runs-on: ubuntu-latest\n    steps:\n      - run: make test\n")
			if _, err := Parse(data); err == nil {
				t.Fatal("Parse() accepted concurrency without a group")
			}
		})
	}
}

func TestParseJobConcurrency(t *testing.T) {
	for _, test := range []struct {
		name               string
		value              string
		wantGroup          string
		wantCancelProgress bool
		wantCancelSource   string
	}{
		{name: "scalar", value: "deploy-${{ matrix.arch }}", wantGroup: "deploy-${{ matrix.arch }}"},
		{name: "mapping", value: "{group: 'deploy-${{ needs.build.result }}', cancel-in-progress: true}", wantGroup: "deploy-${{ needs.build.result }}", wantCancelProgress: true},
		{name: "expression", value: "{group: deploy, cancel-in-progress: '${{ matrix.environment != ''production'' }}'}", wantGroup: "deploy", wantCancelSource: "${{ matrix.environment != 'production' }}"},
	} {
		t.Run(test.name, func(t *testing.T) {
			data := []byte("name: CI\non: push\njobs:\n  build:\n    concurrency: " + test.value + "\n    runs-on: ubuntu-latest\n    steps:\n      - run: make test\n")
			definition, err := Parse(data)
			if err != nil {
				t.Fatal(err)
			}
			concurrency := definition.Jobs["build"].Concurrency
			if concurrency.Group != test.wantGroup || concurrency.CancelInProgress.Value != test.wantCancelProgress || concurrency.CancelInProgress.Expression != test.wantCancelSource {
				t.Fatalf("job concurrency = %#v", concurrency)
			}
		})
	}
}

func TestParseConcurrencyCancelInProgress(t *testing.T) {
	tests := []struct {
		name       string
		value      string
		wantValue  bool
		wantSource string
	}{
		{name: "true literal", value: "true", wantValue: true},
		{name: "false literal", value: "false"},
		{name: "expression", value: "${{ github.ref != 'refs/heads/main' }}", wantSource: "${{ github.ref != 'refs/heads/main' }}"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			data := []byte("name: CI\non: push\nconcurrency:\n  group: ci\n  cancel-in-progress: " + tt.value + "\n" + minimalJob)
			definition, err := Parse(data)
			if err != nil {
				t.Fatal(err)
			}
			if definition.Concurrency.CancelInProgress.Value != tt.wantValue || definition.Concurrency.CancelInProgress.Expression != tt.wantSource {
				t.Fatalf("cancel-in-progress = %#v", definition.Concurrency.CancelInProgress)
			}
		})
	}
}

func TestParseConcurrencyCancelInProgressAlias(t *testing.T) {
	for _, test := range []struct {
		name       string
		value      string
		wantValue  bool
		wantSource string
	}{
		{name: "literal", value: "true", wantValue: true},
		{name: "expression", value: "\"${{ github.ref != 'refs/heads/main' }}\"", wantSource: "${{ github.ref != 'refs/heads/main' }}"},
	} {
		t.Run(test.name, func(t *testing.T) {
			data := []byte("name: CI\non: push\nenv:\n  CANCEL: &cancel " + test.value + "\nconcurrency:\n  group: ci\n  cancel-in-progress: *cancel\n" + minimalJob)
			definition, err := Parse(data)
			if err != nil {
				t.Fatal(err)
			}
			cancel := definition.Concurrency.CancelInProgress
			if cancel.Value != test.wantValue || cancel.Expression != test.wantSource {
				t.Fatalf("cancel-in-progress = %#v", cancel)
			}
		})
	}
}

func TestParseRejectsInvalidJobConcurrency(t *testing.T) {
	for _, concurrency := range []string{"''", "{}", "{cancel-in-progress: true}", "${{ secrets.TOKEN }}", "{group: deploy, cancel-in-progress: '${{ secrets.TOKEN }}'}", "{group: deploy, cancel-in-progress: '${{ matrix.enabled }} and text'}"} {
		data := []byte("name: CI\non: push\njobs:\n  build:\n    concurrency: " + concurrency + "\n    runs-on: ubuntu-latest\n    steps:\n      - run: make test\n")
		if _, err := Parse(data); err == nil {
			t.Fatalf("Parse() accepted job concurrency %q", concurrency)
		}
	}
}

func TestParseRejectsInvalidConcurrencyCancelInProgress(t *testing.T) {
	tests := []struct {
		name  string
		value string
		want  string
	}{
		{name: "quoted boolean", value: "'true'", want: "must contain exactly one expression"},
		{name: "empty string", value: "''", want: "must contain exactly one expression"},
		{name: "interpolated string", value: "'prefix-${{ github.ref }}'", want: "must contain exactly one expression"},
		{name: "secret", value: "\"${{ secrets.TOKEN != '' }}\"", want: `context "secrets" is unavailable`},
		{name: "job context", value: "${{ matrix.enabled }}", want: `context "matrix" is unavailable`},
		{name: "number", value: "1", want: "must be a boolean or expression"},
		{name: "null", value: "null", want: "must be a boolean or expression"},
		{name: "sequence", value: "[true]", want: "must be a boolean or expression"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			data := []byte("name: CI\non: push\nconcurrency:\n  group: ci\n  cancel-in-progress: " + tt.value + "\n" + minimalJob)
			_, err := Parse(data)
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("Parse() error = %v, want %q", err, tt.want)
			}
		})
	}
}

func TestEvaluateJobConcurrencyUsesDeferredContexts(t *testing.T) {
	concurrency := Concurrency{
		Group:            "${{ github.ref_name }}-${{ needs.build.result }}-${{ strategy['job-index'] }}-${{ matrix.arch }}-${{ inputs.target }}-${{ vars.stage }}",
		CancelInProgress: BooleanExpression{Expression: "${{ needs.build.result == 'success' && matrix.arch == 'arm64' }}"},
	}
	for _, test := range []struct {
		arch       string
		wantCancel bool
	}{
		{arch: "arm64", wantCancel: true},
		{arch: "amd64"},
	} {
		group, cancelInProgress, err := EvaluateJobConcurrency("deploy", concurrency, workflowexpression.Context{Values: map[string]any{
			"github":   map[string]any{"ref_name": "main"},
			"needs":    map[string]any{"build": map[string]any{"result": "success"}},
			"strategy": map[string]any{"job-index": int32(1)},
			"matrix":   map[string]any{"arch": test.arch},
			"inputs":   map[string]any{"target": "production"},
			"vars":     map[string]any{"stage": "release"},
		}})
		if err != nil {
			t.Fatal(err)
		}
		wantGroup := "main-success-1-" + test.arch + "-production-release"
		if group != wantGroup || cancelInProgress != test.wantCancel {
			t.Fatalf("EvaluateJobConcurrency() = %q, %t, want %q, %t", group, cancelInProgress, wantGroup, test.wantCancel)
		}
	}
}

func TestEvaluateConcurrency(t *testing.T) {
	data, err := os.ReadFile("testdata/ci.yaml")
	if err != nil {
		t.Fatal(err)
	}
	definition, err := Parse(data)
	if err != nil {
		t.Fatal(err)
	}
	group, cancel, err := EvaluateConcurrency(definition, Event{RefName: "42/merge", HeadRef: "feature"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if group != "CI-feature" || !cancel {
		t.Errorf("group = %q, cancel = %v", group, cancel)
	}
}

func TestEvaluateConcurrencyCancelInProgressExpression(t *testing.T) {
	definition := &Definition{
		Name: "CI",
		Concurrency: Concurrency{
			Group: "ci-${{ github.ref_name }}",
			CancelInProgress: BooleanExpression{
				Expression: "${{ github.event_name == 'pull_request' && github.ref != 'refs/heads/main' }}",
			},
		},
	}
	tests := []struct {
		name  string
		event Event
		want  bool
	}{
		{name: "pull request", event: Event{Name: "pull_request", Ref: "refs/pull/42/merge", RefName: "42/merge"}, want: true},
		{name: "main push", event: Event{Name: "push", Ref: "refs/heads/main", RefName: "main"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			group, cancel, err := EvaluateConcurrency(definition, tt.event, nil)
			if err != nil {
				t.Fatal(err)
			}
			if group != "ci-"+tt.event.RefName || cancel != tt.want {
				t.Fatalf("EvaluateConcurrency() = %q, %v, want %q, %v", group, cancel, "ci-"+tt.event.RefName, tt.want)
			}
		})
	}
}

func TestEvaluateConcurrencyCancelInProgressMissingProperty(t *testing.T) {
	definition := &Definition{
		Name: "CI",
		Concurrency: Concurrency{
			Group:            "ci",
			CancelInProgress: BooleanExpression{Expression: "${{ github.event.pull_request.draft }}"},
		},
	}
	_, _, err := EvaluateConcurrency(definition, Event{Name: "push"}, nil)
	if err == nil || !strings.Contains(err.Error(), "expression returned string, expected boolean") {
		t.Fatalf("EvaluateConcurrency() error = %v", err)
	}

	definition.Concurrency.CancelInProgress.Expression = "${{ github.event.pull_request.draft == true }}"
	_, cancel, err := EvaluateConcurrency(definition, Event{Name: "push"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if cancel {
		t.Fatal("comparison with a missing property requested cancellation")
	}
}

func TestEvaluateConcurrencyCancelInProgressRejectsInvalidTypes(t *testing.T) {
	tests := []struct {
		expression string
		wantType   string
	}{
		{expression: "${{ github.ref_name }}", wantType: "string"},
		{expression: "${{ 1 }}", wantType: "number"},
		{expression: "${{ fromJSON('[true]') }}", wantType: "array"},
	}
	for _, tt := range tests {
		t.Run(tt.wantType, func(t *testing.T) {
			definition := &Definition{
				Name: "CI",
				Concurrency: Concurrency{
					Group:            "ci",
					CancelInProgress: BooleanExpression{Expression: tt.expression},
				},
			}
			_, _, err := EvaluateConcurrency(definition, Event{RefName: "main"}, nil)
			if err == nil || !strings.Contains(err.Error(), "expression returned "+tt.wantType+", expected boolean") {
				t.Fatalf("EvaluateConcurrency() error = %v", err)
			}
		})
	}
}

func TestEvaluateConcurrencyCancelInProgressMasksSensitiveErrors(t *testing.T) {
	definition := &Definition{
		Name: "CI",
		Concurrency: Concurrency{
			Group:            "ci",
			CancelInProgress: BooleanExpression{Expression: "${{ format(vars.FORMAT, vars.VALUE) }}"},
		},
	}
	variables := map[string]any{
		"FORMAT": workflowexpression.Secret("{9}"),
		"VALUE":  workflowexpression.Secret("super-secret"),
	}
	_, _, err := EvaluateConcurrency(definition, Event{}, variables)
	if err == nil {
		t.Fatal("EvaluateConcurrency() accepted an invalid secret-derived format")
	}
	if strings.Contains(err.Error(), "{9}") || strings.Contains(err.Error(), "super-secret") {
		t.Fatalf("EvaluateConcurrency() exposed sensitive content: %v", err)
	}
}

func TestEvaluateConcurrencyUsesEventPayload(t *testing.T) {
	definition := &Definition{Name: "CI", Concurrency: Concurrency{Group: "pr-${{ github.event.pull_request.number }}-${{ github.event.sender.login }}"}}
	event := Event{
		Name: "pull_request",
		Payload: map[string]any{
			"pull_request": map[string]any{"number": float64(42)},
			"sender":       map[string]any{"login": "octocat"},
		},
	}
	group, _, err := EvaluateConcurrency(definition, event, nil)
	if err != nil {
		t.Fatal(err)
	}
	if group != "pr-42-octocat" {
		t.Fatalf("concurrency group = %q", group)
	}
}

func TestEvaluateConcurrencyUsesRefNameFallback(t *testing.T) {
	definition := &Definition{
		Name:        "CI",
		Concurrency: Concurrency{Group: "${{ github.head_ref || github.ref_name }}"},
	}
	group, _, err := EvaluateConcurrency(definition, Event{Name: "push", RefName: "main"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if group != "main" {
		t.Errorf("group = %q, want main", group)
	}
}

func TestEvaluateConcurrencyUsesInputs(t *testing.T) {
	definition := &Definition{
		Name:        "Deploy",
		Concurrency: Concurrency{Group: "deploy-${{ inputs.environment }}-${{ github.event.inputs.environment }}"},
	}
	group, _, err := EvaluateConcurrency(definition, Event{Inputs: map[string]string{"environment": "staging"}, InputValues: map[string]any{"environment": "staging"}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if group != "deploy-staging-staging" {
		t.Errorf("group = %q, want deploy-staging-staging", group)
	}
}

func TestEvaluateConcurrencyUsesRepositoryVariables(t *testing.T) {
	definition := &Definition{
		Name:        "Deploy",
		Concurrency: Concurrency{Group: "deploy-${{ vars.ENVIRONMENT }}"},
	}
	group, _, err := EvaluateConcurrency(definition, Event{}, map[string]string{"ENVIRONMENT": "production"})
	if err != nil {
		t.Fatal(err)
	}
	if group != "deploy-production" {
		t.Errorf("group = %q, want deploy-production", group)
	}
}

func TestEvaluateConcurrencyUsesPullRequestMetadata(t *testing.T) {
	definition := &Definition{
		Name:        "Fork E2E",
		Concurrency: Concurrency{Group: "fork-e2e-${{ github.event.pull_request.number }}-${{ github.event.pull_request.head.repo.full_name }}-${{ github.event.pull_request.head.sha }}-${{ github.event.pull_request.base.sha }}-${{ github.event.pull_request.merge_ref }}"},
	}
	baseSHA := strings.Repeat("b", 40)
	event := Event{
		Name: "pull_request_target", SHA: baseSHA, HeadRef: "feature", BaseRef: "main",
		PullRequest: &PullRequest{
			Number: 42, HeadRef: "feature", HeadSHA: strings.Repeat("a", 40), BaseRef: "main",
			HeadRepository: Repository{ID: 2, Owner: "contributor", Name: "example"},
		},
	}
	group, _, err := EvaluateConcurrency(definition, event, nil)
	if err != nil {
		t.Fatal(err)
	}
	want := "fork-e2e-42-contributor/example-" + strings.Repeat("a", 40) + "-" + baseSHA + "-refs/pull/42/merge"
	if group != want {
		t.Errorf("group = %q, want %q", group, want)
	}
}

func TestEvaluateConcurrencyUsesPullRequestIntegrationRevision(t *testing.T) {
	definition := &Definition{Name: "CI", Concurrency: Concurrency{Group: "pr-${{ github.event.pull_request.merge_commit_sha }}-${{ github.event.pull_request.base.sha }}"}}
	sha := strings.Repeat("a", 40)
	baseSHA := strings.Repeat("b", 40)
	group, _, err := EvaluateConcurrency(definition, Event{Name: "pull_request", SHA: sha, BaseSHA: baseSHA, PullRequest: &PullRequest{Number: 42}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if group != "pr-"+sha+"-"+baseSHA {
		t.Fatalf("group = %q, want %q", group, "pr-"+sha+"-"+baseSHA)
	}
}

func TestEvaluateConcurrencyUsesBoundedEventMetadata(t *testing.T) {
	definition := &Definition{
		Name:        "Events",
		Concurrency: Concurrency{Group: "${{ github.event.workflow_run.conclusion }}-${{ github.event.issue.number }}-${{ github.event.comment.body }}-${{ github.event.review.body }}-${{ github.event.release.tag_name }}"},
	}
	event := Event{
		Name:        "release",
		RefName:     "v1.2.3",
		WorkflowRun: &WorkflowRunEvent{Conclusion: "success", HeadSHA: strings.Repeat("a", 40)},
		Issue:       &IssueEvent{Number: 17, Body: "Issue body"},
		Comment:     &CommentEvent{Body: "comment"},
		Review:      &ReviewEvent{Body: "review"},
	}
	group, _, err := EvaluateConcurrency(definition, event, nil)
	if err != nil {
		t.Fatal(err)
	}
	if group != "success-17-comment-review-v1.2.3" {
		t.Fatalf("group = %q", group)
	}
}

func TestEvaluateConcurrencyUsesEmptyStringForMissingProperty(t *testing.T) {
	definition := &Definition{Name: "CI", Concurrency: Concurrency{Group: "deploy-${{ github.head_ref }}"}}
	group, _, err := EvaluateConcurrency(definition, Event{Name: "push", RefName: "main"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if group != "deploy-" {
		t.Fatalf("group = %q, want deploy-", group)
	}
}

func TestEvaluateConcurrencyRejectsEmptyEvaluatedGroup(t *testing.T) {
	definition := &Definition{Name: "CI", Concurrency: Concurrency{Group: "${{ github.head_ref }}"}}
	if _, _, err := EvaluateConcurrency(definition, Event{Name: "push", RefName: "main"}, nil); err == nil {
		t.Fatal("EvaluateConcurrency() accepted an empty evaluated group")
	}
}

func TestParseAcceptsExternalAction(t *testing.T) {
	definition, err := Parse([]byte("name: CI\non: push\njobs:\n  build:\n    runs-on: ubuntu-latest\n    steps:\n      - uses: example/action/path@v1\n        with:\n          input: value\n"))
	if err != nil {
		t.Fatal(err)
	}
	if definition.Jobs["build"].Steps[0].Uses != "example/action/path@v1" {
		t.Errorf("action = %q", definition.Jobs["build"].Steps[0].Uses)
	}
}

func TestParseAcceptsRunsOnLabels(t *testing.T) {
	definition, err := Parse([]byte("name: CI\non: push\njobs:\n  build:\n    runs-on: [self-hosted, Linux, ARM64]\n    steps:\n      - run: make test\n"))
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"self-hosted", "linux", "arm64"}
	got := []string(definition.Jobs["build"].RunsOn)
	if !slices.Equal(got, want) {
		t.Errorf("runs-on = %v, want %v", got, want)
	}
}

func TestParseAndExpandMatrixStrategy(t *testing.T) {
	definition, err := Parse([]byte("name: Release\non: push\njobs:\n  build:\n    strategy:\n      max-parallel: 1\n      matrix:\n        arch: [amd64, arm64]\n        variant: [default, race]\n    runs-on: '${{ matrix.arch }}'\n    steps:\n      - run: 'make image ARCH=${{ matrix.arch }}'\n"))
	if err != nil {
		t.Fatal(err)
	}
	strategy := definition.Jobs["build"].Strategy
	if strategy.MaxParallel != 1 {
		t.Fatalf("max-parallel = %d, want 1", strategy.MaxParallel)
	}
	if !strategy.FailFast {
		t.Fatal("fail-fast defaulted to false")
	}
	combinations := MatrixCombinations(strategy)
	if len(combinations) != 4 {
		t.Fatalf("matrix combinations = %d, want 4", len(combinations))
	}
	want := []string{"amd64/default", "amd64/race", "arm64/default", "arm64/race"}
	for index, combination := range combinations {
		got := fmt.Sprintf("%v/%v", combination["arch"], combination["variant"])
		if got != want[index] {
			t.Errorf("combination %d = %q, want %q", index, got, want[index])
		}
	}
}

func TestEvaluateMatrixFromDependencyOutput(t *testing.T) {
	definition, err := Parse([]byte("name: Release\non: push\njobs:\n  prepare:\n    runs-on: ubuntu-latest\n    steps:\n      - run: prepare\n  build:\n    needs: prepare\n    strategy:\n      matrix: ${{ fromJSON(needs.prepare.outputs.matrix) }}\n    runs-on: '${{ matrix.runner }}'\n    steps:\n      - run: build\n"))
	if err != nil {
		t.Fatal(err)
	}
	strategy := definition.Jobs["build"].Strategy
	if !MatrixRequiresEvaluation(strategy) || !MatrixUsesNeeds(strategy) {
		t.Fatalf("dynamic matrix was not recognized: %#v", strategy.Matrix)
	}
	combinations, err := EvaluateMatrix("build", strategy, workflowexpression.Context{Values: map[string]any{
		"needs": map[string]any{"prepare": map[string]any{"outputs": map[string]any{
			"matrix": `{"runner":["ubuntu-latest","ubuntu-24.04-arm"],"exclude":[{"runner":"ubuntu-latest"}],"include":[{"runner":"self-hosted","arch":"amd64"}]}`,
		}}},
	}})
	if err != nil {
		t.Fatal(err)
	}
	if len(combinations) != 2 || combinations[0]["runner"] != "ubuntu-24.04-arm" || combinations[1]["runner"] != "self-hosted" || combinations[1]["arch"] != "amd64" {
		t.Fatalf("matrix combinations = %#v", combinations)
	}
}

func TestEvaluateMatrixAxisExpression(t *testing.T) {
	definition, err := Parse([]byte("name: Release\non: push\njobs:\n  prepare:\n    runs-on: ubuntu-latest\n    steps:\n      - run: prepare\n  build:\n    needs: prepare\n    strategy:\n      matrix:\n        arch: ${{ fromJSON(needs.prepare.outputs.arches) }}\n        mode: [default, '${{ inputs.mode }}']\n    runs-on: ubuntu-latest\n    steps:\n      - run: build\n"))
	if err != nil {
		t.Fatal(err)
	}
	combinations, err := EvaluateMatrix("build", definition.Jobs["build"].Strategy, workflowexpression.Context{Values: map[string]any{
		"needs":  map[string]any{"prepare": map[string]any{"outputs": map[string]any{"arches": `["amd64","arm64"]`}}},
		"inputs": map[string]any{"mode": "race"},
	}})
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"amd64/default", "amd64/race", "arm64/default", "arm64/race"}
	for index, combination := range combinations {
		if got := fmt.Sprintf("%v/%v", combination["arch"], combination["mode"]); got != want[index] {
			t.Errorf("combination %d = %q, want %q", index, got, want[index])
		}
	}
}

func TestMatrixIncludeAndExclude(t *testing.T) {
	definition, err := Parse([]byte("name: Release\non: push\njobs:\n  build:\n    strategy:\n      matrix:\n        fruit: [apple, pear]\n        animal: [cat, dog]\n        exclude:\n          - animal: dog\n            fruit: pear\n        include:\n          - color: green\n          - color: pink\n            animal: cat\n          - fruit: banana\n          - fruit: banana\n            animal: cat\n    runs-on: ubuntu-latest\n    steps:\n      - run: build\n"))
	if err != nil {
		t.Fatal(err)
	}
	combinations := MatrixCombinations(definition.Jobs["build"].Strategy)
	want := []map[string]any{
		{"animal": "cat", "fruit": "apple", "color": "pink"},
		{"animal": "cat", "fruit": "pear", "color": "pink"},
		{"animal": "dog", "fruit": "apple", "color": "green"},
		{"fruit": "banana"},
		{"animal": "cat", "fruit": "banana"},
	}
	if !reflect.DeepEqual(combinations, want) {
		t.Fatalf("matrix combinations = %#v, want %#v", combinations, want)
	}
}

func TestMatrixIncludeOnly(t *testing.T) {
	definition, err := Parse([]byte("name: Release\non: push\njobs:\n  build:\n    strategy:\n      matrix:\n        include:\n          - runner: ubuntu-latest\n            arch: amd64\n          - runner: ubuntu-24.04-arm\n            arch: arm64\n    runs-on: ${{ matrix.runner }}\n    steps:\n      - run: build\n"))
	if err != nil {
		t.Fatal(err)
	}
	combinations := MatrixCombinations(definition.Jobs["build"].Strategy)
	want := []map[string]any{
		{"runner": "ubuntu-latest", "arch": "amd64"},
		{"runner": "ubuntu-24.04-arm", "arch": "arm64"},
	}
	if !reflect.DeepEqual(combinations, want) {
		t.Fatalf("matrix combinations = %#v, want %#v", combinations, want)
	}
}

func TestMatrixLimitAppliesAfterTransformations(t *testing.T) {
	values := make([]any, maxMatrixJobs)
	for index := range values {
		values[index] = index
	}
	strategy := Strategy{configured: true, Matrix: MatrixDefinition{
		Axes:    map[string]MatrixAxis{"index": {Values: values}},
		Include: MatrixEntries{Values: []map[string]any{{"index": "extra"}}},
	}}
	_, err := EvaluateMatrix("build", strategy, workflowexpression.Context{})
	if err == nil || !strings.Contains(err.Error(), "more than 256 jobs") {
		t.Fatalf("error = %v, want final matrix size error", err)
	}
}

func TestMatrixLimitBoundsExcludedCartesianProduct(t *testing.T) {
	axes := make(map[string]MatrixAxis)
	for _, name := range []string{"a", "b", "c", "d", "e", "f", "g", "h", "i"} {
		axes[name] = MatrixAxis{Values: []any{1, 2}}
	}
	strategy := Strategy{configured: true, Matrix: MatrixDefinition{
		Axes: axes,
		Exclude: MatrixEntries{Values: []map[string]any{
			{"i": 1},
			{"i": 2},
		}},
	}}
	_, err := EvaluateMatrix("build", strategy, workflowexpression.Context{})
	if err == nil || !strings.Contains(err.Error(), "more than 256 jobs") {
		t.Fatalf("error = %v, want matrix size error", err)
	}
}

func TestEvaluateMatrixRejectsInvalidDynamicResults(t *testing.T) {
	for _, test := range []struct {
		name   string
		output string
		want   string
	}{
		{name: "invalid JSON", output: "not-json", want: "parse JSON"},
		{name: "unsupported shape", output: `["amd64"]`, want: "must evaluate to a mapping"},
		{name: "empty axis", output: `{"arch":[]}`, want: "must define at least one value"},
	} {
		t.Run(test.name, func(t *testing.T) {
			strategy := Strategy{configured: true, Matrix: MatrixDefinition{Expression: "${{ fromJSON(needs.prepare.outputs.matrix) }}"}}
			_, err := EvaluateMatrix("build", strategy, workflowexpression.Context{Values: map[string]any{
				"needs": map[string]any{"prepare": map[string]any{"outputs": map[string]any{"matrix": test.output}}},
			}})
			if err == nil || !strings.Contains(err.Error(), test.want) {
				t.Fatalf("error = %v, want %q", err, test.want)
			}
		})
	}
}

func TestParseMatrixFailFast(t *testing.T) {
	for _, test := range []struct {
		value string
		want  bool
	}{
		{value: "true", want: true},
		{value: "false", want: false},
	} {
		data := fmt.Sprintf("name: Release\non: push\njobs:\n  build:\n    strategy: {fail-fast: %s, matrix: {arch: [amd64]}}\n    runs-on: ubuntu-latest\n    steps:\n      - run: make image\n", test.value)
		definition, err := Parse([]byte(data))
		if err != nil {
			t.Fatal(err)
		}
		if got := definition.Jobs["build"].Strategy.FailFast; got != test.want {
			t.Errorf("fail-fast %s = %t, want %t", test.value, got, test.want)
		}
	}
}

func TestParseRejectsInvalidMatrixStrategy(t *testing.T) {
	strategies := []string{
		"strategy: {}",
		"strategy: {matrix: {}}",
		"strategy: {matrix: {arch: []}}",
		"strategy: {matrix: {arch: [{name: arm64}]}}",
		"strategy: {matrix: {arch: [" + strings.Repeat("a", maxMatrixValueLength+1) + "]}}",
		"strategy: {max-parallel: 0, matrix: {arch: [amd64]}}",
		"strategy: {fail-fast: [true], matrix: {arch: [amd64]}}",
	}
	for _, strategy := range strategies {
		data := fmt.Sprintf("name: Release\non: push\njobs:\n  build:\n    %s\n    runs-on: ubuntu-latest\n    steps:\n      - run: make image\n", strategy)
		if _, err := Parse([]byte(data)); err == nil {
			t.Errorf("Parse() accepted %s", strategy)
		}
	}
}

func TestEvaluateJobResolvesPlanningExpressions(t *testing.T) {
	job := Job{
		Name:   "Build ${{ github.ref_name }}",
		RunsOn: StringList{"${{ github.ref_name == 'main' && 'Ubuntu-Latest' || 'self-hosted' }}"},
	}
	main, err := EvaluateJob("build", job, workflowexpression.Context{
		Availability: workflowexpression.NewAvailability("github"),
		Values:       map[string]any{"github": map[string]any{"ref_name": "main"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	feature, err := EvaluateJob("build", job, workflowexpression.Context{
		Availability: workflowexpression.NewAvailability("github"),
		Values:       map[string]any{"github": map[string]any{"ref_name": "feature"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if main.Name != "Build main" || len(main.RunsOn) != 1 || main.RunsOn[0] != "ubuntu-latest" {
		t.Fatalf("main job = %#v", main)
	}
	if feature.Name != "Build feature" || len(feature.RunsOn) != 1 || feature.RunsOn[0] != "self-hosted" {
		t.Fatalf("feature job = %#v", feature)
	}
}

func TestEvaluateJobRejectsUnavailablePlanningContext(t *testing.T) {
	job := Job{RunsOn: StringList{"${{ matrix.arch }}"}}
	_, err := EvaluateJob("build", job, workflowexpression.Context{Availability: workflowexpression.NewAvailability("github")})
	if err == nil || !strings.Contains(err.Error(), `context "matrix" is unavailable`) {
		t.Fatalf("error = %v, want unavailable matrix context", err)
	}
}

func TestEvaluateJobResolvesMatrixRunnerLabel(t *testing.T) {
	job := Job{Name: "Build ${{ matrix.arch }}", RunsOn: StringList{"${{ matrix.arch == 'arm64' && 'ubuntu-24.04-arm' || 'ubuntu-latest' }}"}}
	resolved, err := EvaluateJob("build", job, workflowexpression.Context{
		Availability: workflowexpression.NewAvailability("github", "matrix"),
		Values:       map[string]any{"matrix": map[string]any{"arch": "arm64"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if resolved.Name != "Build arm64" || !slices.Equal([]string(resolved.RunsOn), []string{"ubuntu-24.04-arm"}) {
		t.Fatalf("resolved job = %#v", resolved)
	}
}

func TestMatchesGitHubBranchPatterns(t *testing.T) {
	tests := []struct {
		name     string
		patterns []string
		branch   string
		want     bool
	}{
		{name: "double star spans slash", patterns: []string{"releases/**"}, branch: "releases/beta/1", want: true},
		{name: "leading globstar matches zero segments", patterns: []string{"**/main"}, branch: "main", want: true},
		{name: "leading globstar matches nested segments", patterns: []string{"**/main"}, branch: "feature/main", want: true},
		{name: "middle globstar matches zero segments", patterns: []string{"release/**/stable"}, branch: "release/stable", want: true},
		{name: "middle globstar matches nested segments", patterns: []string{"release/**/stable"}, branch: "release/candidate/v1/stable", want: true},
		{name: "single star excludes slash", patterns: []string{"releases/*"}, branch: "releases/beta/1"},
		{name: "plus repeats prior class", patterns: []string{"v[12].[0-9]+.[0-9]+"}, branch: "v2.10.3", want: true},
		{name: "question mark makes prior character optional", patterns: []string{"*.jsx?"}, branch: "page.js", want: true},
		{name: "escaped operator is literal", patterns: []string{`feature\+api`}, branch: "feature+api", want: true},
		{name: "later negative pattern excludes", patterns: []string{"releases/**", "!releases/**-alpha"}, branch: "releases/beta/3-alpha"},
		{name: "later positive pattern includes", patterns: []string{"**", "!releases/**", "releases/stable"}, branch: "releases/stable", want: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := matchesPatterns(tt.patterns, tt.branch); got != tt.want {
				t.Errorf("matchesPatterns(%v, %q) = %v, want %v", tt.patterns, tt.branch, got, tt.want)
			}
		})
	}
}

func TestParseAcceptsGitHubJobID(t *testing.T) {
	definition, err := Parse([]byte("name: CI\non: push\njobs:\n  _Build-1:\n    runs-on: ubuntu-latest\n    steps:\n      - run: make test\n"))
	if err != nil {
		t.Fatal(err)
	}
	if _, found := definition.Jobs["_Build-1"]; !found {
		t.Fatal("valid workflow job ID was not parsed")
	}
}

func TestParseAcceptsStepIDsAndJobOutputs(t *testing.T) {
	definition, err := Parse([]byte("name: CI\non: push\njobs:\n  build:\n    runs-on: ubuntu-latest\n    outputs:\n      artifact: '${{ steps._Build-1.outputs.value }}'\n    steps:\n      - id: _Build-1\n        run: echo value=ready >> \"$GITHUB_OUTPUT\"\n"))
	if err != nil {
		t.Fatal(err)
	}
	job := definition.Jobs["build"]
	if job.Steps[0].ID != "_Build-1" || job.Outputs["artifact"] == nil {
		t.Fatalf("parsed job = %#v", job)
	}
}

func TestParseAcceptsWorkflowEnvironment(t *testing.T) {
	definition, err := Parse([]byte("name: CI\non: workflow_dispatch\nenv:\n  REPOSITORY: '${{ github.repository }}'\n  RUN_URL: '${{ open_actions.run_url }}'\n  TOKEN: '${{ secrets.TOKEN }}'\n  TARGET: '${{ inputs.target }}'\n  REGION: '${{ vars.REGION }}'\n  ENABLED: true\n" + minimalJob))
	if err != nil {
		t.Fatal(err)
	}
	if definition.Env["REPOSITORY"] != "${{ github.repository }}" || definition.Env["RUN_URL"] != "${{ open_actions.run_url }}" || definition.Env["ENABLED"] != true {
		t.Fatalf("workflow environment = %#v", definition.Env)
	}
}

func TestParseAcceptsGitHubEnvironmentVariables(t *testing.T) {
	tests := []string{
		"name: CI\non: push\nenv:\n  GITHUB_SHA: untrusted\n  GITHUB_TOKEN: '${{ secrets.GITHUB_TOKEN }}'\n" + minimalJob,
		"name: CI\non: push\njobs:\n  build:\n    runs-on: ubuntu-latest\n    env:\n      GITHUB_SHA: untrusted\n      GITHUB_TOKEN: '${{ github.token }}'\n    steps:\n      - run: echo test\n",
		"name: CI\non: push\njobs:\n  build:\n    runs-on: ubuntu-latest\n    steps:\n      - run: echo test\n        env:\n          GITHUB_TOKEN: '${{ github.token }}'\n          GITHUB_WORKSPACE: untrusted\n          runner_os: Other\n",
		"name: CI\non: push\njobs:\n  build:\n    runs-on: ubuntu-latest\n    steps:\n      - run: echo test\n        env:\n          RUNNER_CUSTOM: value\n",
	}
	for _, data := range tests {
		if _, err := Parse([]byte(data)); err != nil {
			t.Fatalf("Parse() rejected a GitHub-compatible environment variable: %v", err)
		}
	}
}

func TestParseRejectsInvalidWorkflowEnvironment(t *testing.T) {
	tests := []string{
		"  '': value\n",
		"  " + strings.Repeat("K", maxMapKeyLength+1) + ": value\n",
		"  VALUE: [not, scalar]\n",
		"  VALUE: " + strings.Repeat("x", MaxMapValueBytes+1) + "\n",
	}
	for _, environment := range tests {
		data := "name: CI\non: push\nenv:\n" + environment + minimalJob
		if _, err := Parse([]byte(data)); err == nil {
			t.Fatal("Parse() accepted an invalid workflow environment")
		}
	}
}

func TestParseRejectsInvalidOrDuplicateStepIDs(t *testing.T) {
	for _, steps := range []string{
		"      - id: 1build\n        run: true\n",
		"      - id: build.test\n        run: true\n",
		"      - id: Build\n        run: true\n      - id: build\n        run: true\n",
		"      - id: " + strings.Repeat("a", MaxStepIDLength+1) + "\n        run: true\n",
	} {
		data := "name: CI\non: push\njobs:\n  build:\n    runs-on: ubuntu-latest\n    steps:\n" + steps
		if _, err := Parse([]byte(data)); err == nil {
			t.Fatalf("Parse() accepted invalid steps:\n%s", steps)
		}
	}
}

func TestParseRejectsInvalidJobOutputs(t *testing.T) {
	for _, outputs := range []string{
		"      1value: ready\n",
		"      value: [not, scalar]\n",
		"      value: '${{ unknown.value }}'\n",
	} {
		data := "name: CI\non: push\njobs:\n  build:\n    runs-on: ubuntu-latest\n    outputs:\n" + outputs + "    steps:\n      - run: true\n"
		if _, err := Parse([]byte(data)); err == nil {
			t.Fatalf("Parse() accepted invalid outputs:\n%s", outputs)
		}
	}
}

func TestParseRejectsInvalidJobID(t *testing.T) {
	for _, id := range []string{"1build", "build.test", strings.Repeat("a", maxJobIDLength+1)} {
		data := fmt.Sprintf("name: CI\non: push\njobs:\n  %s:\n    runs-on: ubuntu-latest\n    steps:\n      - run: make test\n", id)
		if _, err := Parse([]byte(data)); err == nil {
			t.Errorf("Parse() accepted workflow job ID %q", id)
		}
	}
}

func TestParseRejectsNonASCIIRunsOnLabel(t *testing.T) {
	_, err := Parse([]byte("name: CI\non: push\njobs:\n  build:\n    runs-on: [self-hosted, Línux]\n    steps:\n      - run: make test\n"))
	if err == nil {
		t.Fatal("non-ASCII runs-on label was accepted")
	}
}

func TestParseRejectsInvalidActionReference(t *testing.T) {
	_, err := Parse([]byte("name: CI\non: push\njobs:\n  build:\n    runs-on: ubuntu-latest\n    steps:\n      - uses: ./../local-action\n"))
	if err == nil {
		t.Fatal("Parse() accepted an invalid action reference")
	}
}

func TestParseRejectsUnknownField(t *testing.T) {
	_, err := Parse([]byte("name: CI\non: push\njobs:\n  build:\n    runs-on: ubuntu-latest\n    unsupported-field: true\n    steps:\n      - run: true\n"))
	if err == nil {
		t.Fatal("Parse() accepted an unsupported field")
	}
}

func TestParseJobTimeoutMinutes(t *testing.T) {
	for _, test := range []struct {
		name    string
		field   string
		want    int64
		wantErr bool
	}{
		{name: "default", want: DefaultJobTimeoutMinutes},
		{name: "explicit", field: "    timeout-minutes: 90\n", want: 90},
		{name: "zero", field: "    timeout-minutes: 0\n", wantErr: true},
		{name: "negative", field: "    timeout-minutes: -1\n", wantErr: true},
		{name: "fractional", field: "    timeout-minutes: 1.5\n", wantErr: true},
		{name: "quoted", field: "    timeout-minutes: '10'\n", wantErr: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			definition, err := Parse([]byte("name: CI\non: push\njobs:\n  build:\n    runs-on: ubuntu-latest\n" + test.field + "    steps:\n      - run: true\n"))
			if test.wantErr {
				if err == nil {
					t.Fatal("Parse() accepted invalid timeout-minutes")
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if got := definition.Jobs["build"].TimeoutMinutes.Minutes(); got != test.want {
				t.Fatalf("timeout-minutes = %d, want %d", got, test.want)
			}
		})
	}
}

func TestEvaluateJobTimeoutMinutesExpression(t *testing.T) {
	definition, err := Parse([]byte("name: CI\non: push\njobs:\n  build:\n    runs-on: ubuntu-latest\n    timeout-minutes: ${{ matrix.timeout }}\n    steps:\n      - run: true\n"))
	if err != nil {
		t.Fatal(err)
	}
	job, err := EvaluateJob("build", definition.Jobs["build"], workflowexpression.Context{
		Availability: workflowexpression.NewAvailability("matrix"),
		Values:       map[string]any{"matrix": map[string]any{"timeout": float64(75)}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if got := job.TimeoutMinutes.Minutes(); got != 75 {
		t.Fatalf("timeout-minutes = %d, want 75", got)
	}
}

func TestParseAcceptsWorkflowExpressions(t *testing.T) {
	tests := []struct {
		name string
		job  string
	}{
		{name: "job environment", job: "    env:\n      VALUE: '${{ github.sha }}'\n    steps:\n      - run: echo test\n"},
		{name: "step environment", job: "    steps:\n      - run: echo test\n        env:\n          VALUE: '${{ github.sha }}'\n"},
		{name: "action input", job: "    steps:\n      - uses: actions/example@v1\n        with:\n          value: '${{ github.sha }}'\n"},
		{name: "run script", job: "    steps:\n      - run: 'echo ${{ github.sha }}'\n"},
		{name: "Open Actions context", job: "    steps:\n      - run: 'echo ${{ open_actions.run_url }}'\n"},
		{name: "working directory", job: "    steps:\n      - run: echo test\n        working-directory: '${{ github.workspace }}'\n"},
		{name: "step condition", job: "    steps:\n      - run: echo test\n        if: github.ref_name == 'main'\n"},
		{name: "hash files", job: "    steps:\n      - run: \"echo ${{ hashFiles('**/*.go') }}\"\n"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			data := []byte("name: CI\non: push\njobs:\n  build:\n    runs-on: ubuntu-latest\n" + tt.job)
			if _, err := Parse(data); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestParseAcceptsWorkflowStepContinueOnError(t *testing.T) {
	definition, err := Parse([]byte("name: CI\non: push\njobs:\n  build:\n    runs-on: ubuntu-latest\n    steps:\n      - run: make test\n        continue-on-error: true\n      - run: make integration-test\n        continue-on-error: ${{ inputs.experimental && hashFiles('**/*.go') != '' }}\n"))
	if err != nil {
		t.Fatal(err)
	}
	steps := definition.Jobs["build"].Steps
	if steps[0].ContinueOnError != true || steps[1].ContinueOnError != "${{ inputs.experimental && hashFiles('**/*.go') != '' }}" {
		t.Fatalf("continue-on-error values = %#v, %#v", steps[0].ContinueOnError, steps[1].ContinueOnError)
	}
}

func TestParseRejectsInvalidWorkflowStepContinueOnError(t *testing.T) {
	base := "name: CI\non: push\njobs:\n  build:\n    runs-on: ubuntu-latest\n    steps:\n      - run: make test\n        continue-on-error: "
	for name, value := range map[string]string{
		"string":              "'true'",
		"number":              "1",
		"sequence":            "[true]",
		"embedded expression": "'value-${{ inputs.experimental }}'",
		"status function":     "${{ success() }}",
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := Parse([]byte(base + value + "\n")); err == nil {
				t.Fatal("Parse() accepted an invalid continue-on-error value")
			}
		})
	}
}

func TestParseRejectsInvalidOrUnavailableWorkflowExpressions(t *testing.T) {
	tests := []struct {
		name string
		data string
	}{
		{
			name: "unclosed expression",
			data: "name: CI\non: push\njobs:\n  build:\n    runs-on: ubuntu-latest\n    steps:\n      - run: 'echo ${{ github.sha'\n",
		},
		{
			name: "secret in condition",
			data: "name: CI\non: push\njobs:\n  build:\n    runs-on: ubuntu-latest\n    steps:\n      - run: echo test\n        if: secrets.TOKEN\n",
		},
		{
			name: "secret in concurrency",
			data: "name: CI\non: push\nconcurrency: '${{ secrets.TOKEN }}'\njobs:\n  build:\n    runs-on: ubuntu-latest\n    steps:\n      - run: echo test\n",
		},
		{
			name: "workflow environment dependency",
			data: "name: CI\non: push\nenv:\n  FIRST: value\n  SECOND: '${{ env.FIRST }}'\njobs:\n  build:\n    runs-on: ubuntu-latest\n    steps:\n      - run: echo test\n",
		},
		{
			name: "matrix in workflow environment",
			data: "name: CI\non: push\nenv:\n  ARCH: '${{ matrix.arch }}'\njobs:\n  build:\n    runs-on: ubuntu-latest\n    steps:\n      - run: echo test\n",
		},
		{
			name: "hash files in job environment",
			data: "name: CI\non: push\njobs:\n  build:\n    runs-on: ubuntu-latest\n    env:\n      HASH: \"${{ hashFiles('**') }}\"\n    steps:\n      - run: echo test\n",
		},
		{
			name: "hash files in job output",
			data: "name: CI\non: push\njobs:\n  build:\n    runs-on: ubuntu-latest\n    outputs:\n      digest: \"${{ hashFiles('**') }}\"\n    steps:\n      - run: echo test\n",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := Parse([]byte(tt.data)); err == nil {
				t.Fatal("Parse() accepted an invalid workflow expression")
			}
		})
	}
}

func TestParseRejectsUnknownTriggerField(t *testing.T) {
	_, err := Parse([]byte("name: CI\non:\n  push:\n    unknown-filter: [main]\njobs:\n  build:\n    runs-on: ubuntu-latest\n    steps:\n      - run: echo test\n"))
	if err == nil {
		t.Fatal("Parse() accepted an unsupported trigger field")
	}
}

func TestParseRejectsWithOnRunStep(t *testing.T) {
	data := []byte("name: CI\non: push\njobs:\n  build:\n    runs-on: ubuntu-latest\n    steps:\n      - run: echo test\n        with:\n          value: ignored\n")
	if _, err := Parse(data); err == nil {
		t.Fatal("Parse() accepted with on a run step")
	}
}

func TestParseRejectsDuplicateCustomMappingKeys(t *testing.T) {
	for _, tt := range []struct {
		name string
		data string
	}{
		{
			name: "trigger event",
			data: "name: CI\non:\n  push:\n  push:\njobs:\n  build:\n    runs-on: ubuntu-latest\n    steps:\n      - run: echo test\n",
		},
		{
			name: "event filter",
			data: "name: CI\non:\n  push:\n    branches: [main]\n    branches: [feature]\njobs:\n  build:\n    runs-on: ubuntu-latest\n    steps:\n      - run: echo test\n",
		},
		{
			name: "concurrency",
			data: "name: CI\non: push\nconcurrency:\n  group: first\n  group: second\njobs:\n  build:\n    runs-on: ubuntu-latest\n    steps:\n      - run: echo test\n",
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := Parse([]byte(tt.data)); err == nil {
				t.Fatal("Parse() accepted duplicate mapping keys")
			}
		})
	}
}

func TestParseRejectsUnsupportedTriggerConfiguration(t *testing.T) {
	tests := []struct {
		name    string
		trigger string
	}{
		{name: "event", trigger: "schedule"},
		{name: "push activity type", trigger: "push:\n    types: [created]"},
		{name: "pull request activity type", trigger: "pull_request:\n    types: [typo]"},
		{name: "branch pattern", trigger: "push:\n    branches: ['[invalid']"},
		{name: "branch quantifier without atom", trigger: "push:\n    branches: ['?invalid']"},
		{name: "only negative branch patterns", trigger: "push:\n    branches: ['!main']"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			data := []byte("name: CI\non:\n  " + tt.trigger + "\njobs:\n  build:\n    runs-on: ubuntu-latest\n    steps:\n      - run: echo test\n")
			if _, err := Parse(data); err == nil {
				t.Fatal("Parse() accepted unsupported trigger configuration")
			}
		})
	}
}

func TestParseNormalizesRunsOnLabels(t *testing.T) {
	definition, err := Parse([]byte("name: CI\non: push\njobs:\n  build:\n    runs-on: [Self-Hosted, LINUX]\n    steps:\n      - run: make test\n"))
	if err != nil {
		t.Fatal(err)
	}
	if got := []string(definition.Jobs["build"].RunsOn); !slices.Equal(got, []string{"self-hosted", "linux"}) {
		t.Fatalf("normalized runs-on = %v", got)
	}
}

func TestParseRejectsNonStringRunsOnLabels(t *testing.T) {
	for _, runsOn := range []string{"true", "123", "[self-hosted, true]", "[linux, 123]"} {
		data := []byte("name: CI\non: push\njobs:\n  build:\n    runs-on: " + runsOn + "\n    steps:\n      - run: make test\n")
		if _, err := Parse(data); err == nil {
			t.Fatalf("Parse() accepted runs-on: %s", runsOn)
		}
	}
}

func TestParseEnforcesWorkflowConfigurationBounds(t *testing.T) {
	base := "name: CI\non: push\njobs:\n  build:\n    runs-on: ubuntu-latest\n    steps:\n"
	tests := []struct {
		name string
		data string
	}{
		{name: "workflow bytes", data: strings.Repeat("x", maxWorkflowBytes+1)},
		{name: "steps", data: base + strings.Repeat("      - run: true\n", maxSteps+1)},
		{name: "run script", data: base + "      - run: " + strings.Repeat("x", MaxRunScriptBytes+1) + "\n"},
		{name: "working directory", data: base + "      - run: true\n        working-directory: " + strings.Repeat("x", MaxWorkingDirectoryLength+1) + "\n"},
		{name: "step name", data: base + "      - name: " + strings.Repeat("x", MaxStepNameLength+1) + "\n        run: true\n"},
		{name: "condition", data: base + "      - if: ${{ '" + strings.Repeat("x", MaxConditionBytes+1) + "' }}\n        run: true\n"},
		{name: "continue-on-error", data: base + "      - continue-on-error: ${{ '" + strings.Repeat("x", MaxConditionBytes+1) + "' }}\n        run: true\n"},
		{name: "aggregate job content", data: base + "      - run: " + strings.Repeat("x", 60_000) + "\n      - run: " + strings.Repeat("x", 60_000) + "\n"},
		{name: "condition aggregate content", data: base + "      - if: ${{ '" + strings.Repeat("x", 50_000) + "' }}\n        run: " + strings.Repeat("x", 60_000) + "\n"},
		{name: "concurrency cancellation aggregate content", data: "name: CI\non: push\njobs:\n  build:\n    concurrency:\n      group: deploy\n      cancel-in-progress: ${{ '" + strings.Repeat("x", 50_000) + "' != '' }}\n    runs-on: ubuntu-latest\n    steps:\n      - run: " + strings.Repeat("x", 60_000) + "\n"},
		{name: "workflow environment aggregate content", data: "name: CI\non: push\nenv:\n  VALUE: " + strings.Repeat("x", 50_000) + "\njobs:\n  build:\n    runs-on: ubuntu-latest\n    steps:\n      - run: " + strings.Repeat("x", 60_000) + "\n"},
		{name: "branch patterns", data: workflowWithBranchPatterns(maxBranchPatterns + 1)},
		{name: "environment entries", data: workflowWithEnvironment(maxMapEntries + 1)},
		{name: "workflow environment entries", data: workflowWithWorkflowEnvironment(maxMapEntries + 1)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := Parse([]byte(tt.data)); err == nil {
				t.Fatal("Parse() accepted configuration above its documented bound")
			}
		})
	}

	accepted := base + strings.Repeat("      - run: true\n", maxSteps)
	if _, err := Parse([]byte(accepted)); err != nil {
		t.Fatalf("Parse() rejected step count at the boundary: %v", err)
	}
}

func workflowWithBranchPatterns(count int) string {
	var builder strings.Builder
	builder.WriteString("name: CI\non:\n  push:\n    branches:\n")
	for index := 0; index < count; index++ {
		fmt.Fprintf(&builder, "      - branch-%d\n", index)
	}
	builder.WriteString("jobs:\n  build:\n    runs-on: ubuntu-latest\n    steps:\n      - run: true\n")
	return builder.String()
}

func workflowWithEnvironment(count int) string {
	var builder strings.Builder
	builder.WriteString("name: CI\non: push\njobs:\n  build:\n    runs-on: ubuntu-latest\n    env:\n")
	for index := 0; index < count; index++ {
		fmt.Fprintf(&builder, "      KEY_%d: value\n", index)
	}
	builder.WriteString("    steps:\n      - run: true\n")
	return builder.String()
}

func workflowWithWorkflowEnvironment(count int) string {
	var builder strings.Builder
	builder.WriteString("name: CI\non: push\nenv:\n")
	for index := 0; index < count; index++ {
		fmt.Fprintf(&builder, "  KEY_%d: value\n", index)
	}
	builder.WriteString(minimalJob)
	return builder.String()
}

func TestParseAllowsMissingWorkflowName(t *testing.T) {
	definition, err := Parse([]byte("on: push\njobs:\n  build:\n    runs-on: ubuntu-latest\n    steps:\n      - run: echo test\n"))
	if err != nil {
		t.Fatal(err)
	}
	if definition.Name != "" {
		t.Fatalf("workflow name = %q, want empty", definition.Name)
	}
}

func TestParseRejectsLongWorkflowName(t *testing.T) {
	name := strings.Repeat("n", maxWorkflowNameLength+1)
	data := []byte("name: " + name + "\non: push\njobs:\n  build:\n    runs-on: ubuntu-latest\n    steps:\n      - run: echo test\n")
	if _, err := Parse(data); err == nil {
		t.Errorf("Parse() accepted workflow name with %d characters", len(name))
	}
}

func TestJobTimeoutSurvivesPersistedPlanning(t *testing.T) {
	for _, test := range []struct {
		name, field string
		want        int64
	}{
		{name: "default", want: 360},
		{name: "literal", field: "    timeout-minutes: 12\n", want: 12},
		{name: "expression", field: "    timeout-minutes: ${{ fromJSON(needs.prepare.outputs.timeout) }}\n", want: 7},
	} {
		t.Run(test.name, func(t *testing.T) {
			definition, err := Parse([]byte("on: push\njobs:\n  prepare:\n    runs-on: linux\n    steps:\n      - run: prepare\n  build:\n    needs: prepare\n    runs-on: linux\n" + test.field + "    steps:\n      - run: build\n"))
			if err != nil {
				t.Fatal(err)
			}
			data, err := json.Marshal(definition.Jobs["build"])
			if err != nil {
				t.Fatal(err)
			}
			var job Job
			if err := json.Unmarshal(data, &job); err != nil {
				t.Fatal(err)
			}
			resolved, err := EvaluateJob("build", job, workflowexpression.Context{Availability: workflowexpression.NewAvailability("needs"), Values: map[string]any{"needs": map[string]any{"prepare": map[string]any{"outputs": map[string]any{"timeout": "7"}}}}})
			if err != nil {
				t.Fatal(err)
			}
			if resolved.TimeoutMinutes.Minutes() != test.want {
				t.Fatalf("timeout = %d, want %d", resolved.TimeoutMinutes.Minutes(), test.want)
			}
		})
	}
}

func TestBranchesIgnore(t *testing.T) {
	for _, tt := range []struct {
		event   Event
		filters string
		want    bool
	}{
		{Event{Name: "push", Ref: "refs/heads/main", RefName: "main"}, "[main]", false},
		{Event{Name: "push", Ref: "refs/heads/main", RefName: "main"}, "release", true},
		{Event{Name: "push", Ref: "refs/tags/v1", RefName: "v1"}, "[main]", false},
		{Event{Name: "push", Ref: "refs/tags/v1", RefName: "v1"}, "[v1]\n    tags: ['v*']", true},
		{Event{Name: "pull_request", Action: "opened", BaseRef: "releases/beta/3-alpha"}, "['releases/**-alpha']", false},
		{Event{Name: "pull_request_target", Action: "opened", BaseRef: "main", HeadRef: "dev"}, "[dev]", true},
		{Event{Name: "merge_group", Action: "checks_requested", BaseRef: "main"}, "[main]", false},
		{Event{Name: "workflow_run", Action: "completed", BaseRef: "main", WorkflowName: "Build"}, "[main]\n    workflows: [Build]", false},
	} {
		definition, err := Parse([]byte("on:\n  " + tt.event.Name + ":\n    branches-ignore: " + tt.filters + "\n" + minimalJob))
		if err != nil {
			t.Fatal(err)
		}
		if got, ok, err := Match(definition.On, tt.event); err != nil || ok != tt.want {
			t.Errorf("%s branches-ignore %s: Match = %v, %v, %v, want %v", tt.event.Name, tt.filters, got, ok, err, tt.want)
		}
	}
}

func TestInvalidBranchesIgnore(t *testing.T) {
	for _, filter := range []string{"push:\n    branches: [main]\n    branches-ignore: [dev]", "push:\n    branches-ignore: []", "push:\n    branches-ignore: [null]", "push:\n    branches-ignore: ['!main']", "issues:\n    branches-ignore: [main]"} {
		if _, err := Parse([]byte("on:\n  " + filter + "\n" + minimalJob)); err == nil {
			t.Errorf("accepted %s", filter)
		}
	}
}
