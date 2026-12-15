package runner

import (
	"bytes"
	"context"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func TestWorkspaceActions(t *testing.T) {
	if _, err := exec.LookPath("node"); err != nil {
		t.Skip("node is not installed")
	}
	plan := testPlan()
	plan.Steps = []Step{
		{Uses: "./missing", If: "false"},
		{Run: `mkdir local
cat >action.yml <<'YAML'
runs:
  using: composite
  steps:
    - shell: bash
      run: test "$GITHUB_ACTION_PATH" -ef "$GITHUB_WORKSPACE"
    - uses: ./local
      with:
        value: first
YAML
echo invalid >action.yaml
cat >local/action.yaml <<'YAML'
runs:
  using: node20
  pre: pre.js
  main: main.js
  post: post.js
YAML
echo "process.exit(1)" >local/pre.js
cat >local/main.js <<'JS'
if (process.env.GITHUB_ACTION_PATH !== __dirname || process.env.GITHUB_ACTION_REPOSITORY) process.exit(1)
require('fs').appendFileSync(process.env.GITHUB_STATE, 'name=' + process.env.INPUT_VALUE + '\n')
console.log('main ' + process.env.INPUT_VALUE)
JS
echo "console.log('post ' + process.env.STATE_name)" >local/post.js`},
		{Uses: "./"},
		{Uses: "./local/", With: map[string]string{"value": "second"}},
	}
	workspace := filepath.Join(t.TempDir(), "workspace")
	if err := os.Symlink(t.TempDir(), workspace); err != nil {
		t.Fatal(err)
	}
	var logs bytes.Buffer
	if err := testExecutor(t, &logs, &logs).Execute(context.Background(), plan, workspace); err != nil {
		t.Fatalf("%v: %s", err, &logs)
	}
	if !strings.Contains(logs.String(), "main first\nmain second\npost second\npost first\n") {
		t.Fatalf("action lifecycle: %s", &logs)
	}
}

func TestWorkspaceActionErrors(t *testing.T) {
	for _, tt := range []struct{ name, metadata, want string }{
		{"missing", "", "action.yml or action.yaml"},
		{"malformed", "runs: [", "decode action metadata"},
		{"cycle", "runs: {using: composite, steps: [{uses: ./}]}", "cycle detected"},
		{"directory escape", "", "leaves the workspace"},
		{"metadata escape", "", "path escapes from parent"},
		{"script escape", "runs: {using: node20, main: main.js}", "leaves the workspace"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			workspace := t.TempDir()
			plan := testPlan()
			plan.Steps = []Step{{Uses: "./"}}
			if tt.metadata != "" {
				if err := os.WriteFile(filepath.Join(workspace, "action.yml"), []byte(tt.metadata), 0600); err != nil {
					t.Fatal(err)
				}
			}
			if name := map[string]string{"directory escape": "action", "metadata escape": "action.yml", "script escape": "main.js"}[tt.name]; name != "" {
				target := t.TempDir()
				switch name {
				case "action":
					plan.Steps[0].Uses = "./action"
				case "action.yml":
					target = filepath.Join(target, name)
					if err := os.WriteFile(target, []byte(`runs: {using: composite, steps: [{shell: bash, run: "true"}]}`), 0600); err != nil {
						t.Fatal(err)
					}
				case "main.js":
					if _, err := exec.LookPath("node"); err != nil {
						t.Skip("node is not installed")
					}
				}
				if err := os.Symlink(target, filepath.Join(workspace, name)); err != nil {
					t.Fatal(err)
				}
			}
			if err := testExecutor(t, io.Discard, io.Discard).Execute(context.Background(), plan, workspace); err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("error = %v, want %q", err, tt.want)
			}
		})
	}
}
