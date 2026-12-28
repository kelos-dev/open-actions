package manifests

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"slices"
	"strconv"
	"strings"
	"testing"
	"text/template"

	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	k8syaml "k8s.io/apimachinery/pkg/util/yaml"
	"sigs.k8s.io/yaml"
)

func TestWorkloadTemplatesUseConfiguredResources(t *testing.T) {
	chart := Chart()
	valuesData, err := fs.ReadFile(chart, "values.yaml")
	if err != nil {
		t.Fatal(err)
	}

	tests := []struct {
		name      string
		component string
		path      string
	}{
		{name: "controller", component: "controller", path: "templates/deployment.yaml"},
		{name: "artifacts", component: "artifacts", path: "templates/artifact-workload.yaml"},
		{name: "console", component: "console", path: "templates/console-deployment.yaml"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			var values map[string]any
			if err := yaml.Unmarshal(valuesData, &values); err != nil {
				t.Fatalf("parse values: %v", err)
			}
			component := values[test.component].(map[string]any)
			component["resources"] = map[string]any{
				"requests": map[string]any{"cpu": "125m", "memory": "96Mi"},
				"limits":   map[string]any{"cpu": "2", "example.com/accelerator": "1"},
			}

			podSpec := renderWorkloadPodSpec(t, chart, test.path, values)
			if len(podSpec.Containers) != 1 {
				t.Fatalf("containers = %d, want 1", len(podSpec.Containers))
			}
			resources := podSpec.Containers[0].Resources
			assertQuantityEqual(t, resources.Requests[corev1.ResourceCPU], "125m")
			assertQuantityEqual(t, resources.Requests[corev1.ResourceMemory], "96Mi")
			assertQuantityEqual(t, resources.Limits[corev1.ResourceCPU], "2")
			assertQuantityEqual(t, resources.Limits[corev1.ResourceName("example.com/accelerator")], "1")
		})
	}
}

func TestWorkloadImagePullSecrets(t *testing.T) {
	chart := Chart()
	data, err := fs.ReadFile(chart, "values.yaml")
	if err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{"templates/deployment.yaml", "templates/artifact-workload.yaml", "templates/console-deployment.yaml"} {
		t.Run(path, func(t *testing.T) {
			var values map[string]any
			if err := yaml.Unmarshal(data, &values); err != nil {
				t.Fatal(err)
			}
			if got := renderWorkloadPodSpec(t, chart, path, values).ImagePullSecrets; got != nil {
				t.Fatalf("default imagePullSecrets = %v, want omitted", got)
			}
			values["imagePullSecrets"] = []any{map[string]any{"name": "registry"}, map[string]any{"name": "mirror"}}
			want := []corev1.LocalObjectReference{{Name: "registry"}, {Name: "mirror"}}
			if got := renderWorkloadPodSpec(t, chart, path, values).ImagePullSecrets; !slices.Equal(got, want) {
				t.Fatalf("imagePullSecrets = %v, want %v", got, want)
			}
		})
	}
}

func TestControlPlaneReplicaConfiguration(t *testing.T) {
	chart := Chart()
	data, err := fs.ReadFile(chart, "values.yaml")
	if err != nil {
		t.Fatal(err)
	}
	var values map[string]any
	if err := yaml.Unmarshal(data, &values); err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		component, template string
	}{
		{"controller", "deployment"}, {"console", "console-deployment"}, {"artifacts", "artifact-workload"},
	} {
		t.Run(test.component, func(t *testing.T) {
			path := "templates/" + test.template + ".yaml"
			workload := renderWorkload(t, chart, path, values)
			if workload.Replicas != 1 || len(workload.Template.Spec.TopologySpreadConstraints) != 0 {
				t.Fatalf("expected one replica without a spread constraint, got %#v", workload)
			}
			config := values[test.component].(map[string]any)
			if test.component == "artifacts" {
				config = config["s3"].(map[string]any)
				config["enabled"] = true
				config["credentialsSecretName"] = "s3-access"
				if got := renderWorkload(t, chart, path, values); got.Replicas != 1 || len(got.Template.Spec.TopologySpreadConstraints) != 0 {
					t.Fatalf("expected one S3 replica without a spread constraint, got %#v", got)
				}
			}
			config["replicas"] = 3
			workload = renderWorkload(t, chart, path, values)
			pod := workload.Template.Spec
			if workload.Replicas != 3 || len(pod.TopologySpreadConstraints) != 1 {
				t.Fatalf("replicas = %d, spread = %#v", workload.Replicas, pod.TopologySpreadConstraints)
			}
			spread := pod.TopologySpreadConstraints[0]
			if spread.TopologyKey != "kubernetes.io/hostname" || spread.MaxSkew != 1 || spread.WhenUnsatisfiable != corev1.DoNotSchedule || spread.LabelSelector.MatchLabels["app.kubernetes.io/component"] != test.component {
				t.Fatalf("spread = %#v", spread)
			}
			if test.component == "artifacts" {
				container := pod.Containers[0]
				if !slices.Contains(container.Args, "--storage-backend=s3") ||
					pod.Volumes[0].Secret.SecretName != "s3-access" || pod.Volumes[1].EmptyDir == nil {
					t.Fatalf("S3 replicas require mounted credentials and ephemeral scratch space")
				}
			}
		})
	}
}

func TestControlPlaneDisruptionBudgets(t *testing.T) {
	chart := Chart()
	data, err := fs.ReadFile(chart, "values.yaml")
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name                                 string
		controller, console, artifacts       int
		consoleEnabled, artifactsEnabled, s3 bool
		want                                 []string
	}{
		{"single replicas", 1, 1, 1, true, true, true, nil},
		{"controller", 2, 1, 3, true, true, false, []string{"controller"}},
		{"replicated", 2, 2, 3, true, true, true, []string{"artifacts", "console", "controller"}},
		{"disabled", 1, 2, 3, false, false, true, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var values map[string]any
			if err := yaml.Unmarshal(data, &values); err != nil {
				t.Fatal(err)
			}
			values["controller"].(map[string]any)["replicas"] = tc.controller
			console := values["console"].(map[string]any)
			console["enabled"], console["replicas"] = tc.consoleEnabled, tc.console
			artifacts := values["artifacts"].(map[string]any)
			artifacts["enabled"] = tc.artifactsEnabled
			s3 := artifacts["s3"].(map[string]any)
			s3["enabled"], s3["replicas"] = tc.s3, tc.artifacts
			output := renderChartTemplate(t, chart, "templates/disruption-budgets.yaml", values)
			decoder := k8syaml.NewYAMLOrJSONDecoder(bytes.NewReader(output), 4096)
			var got []string
			for {
				var pdb *policyv1.PodDisruptionBudget
				if err := decoder.Decode(&pdb); err == io.EOF {
					break
				} else if err != nil {
					t.Fatal(err)
				}
				if pdb == nil {
					continue
				}
				if pdb.Kind != "PodDisruptionBudget" || pdb.Spec.Selector == nil || pdb.Spec.MaxUnavailable == nil || pdb.Spec.MaxUnavailable.IntValue() != 1 {
					t.Fatalf("unexpected budget: %#v", pdb)
				}
				component := pdb.Spec.Selector.MatchLabels["app.kubernetes.io/component"]
				if pdb.Name != "open-actions-"+component {
					t.Fatalf("budget %q selects component %q", pdb.Name, component)
				}
				got = append(got, component)
			}
			slices.Sort(got)
			if !slices.Equal(got, tc.want) {
				t.Fatalf("budgets = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestArtifactStartupProbe(t *testing.T) {
	chart := Chart()
	data, err := fs.ReadFile(chart, "values.yaml")
	if err != nil {
		t.Fatal(err)
	}
	var values map[string]any
	if err := yaml.Unmarshal(data, &values); err != nil {
		t.Fatal(err)
	}
	pod := renderWorkloadPodSpec(t, chart, "templates/artifact-workload.yaml", values)
	probe := pod.Containers[0].StartupProbe
	if probe == nil || probe.HTTPGet == nil {
		t.Fatal("artifact container requires an HTTP startup probe")
	}
	if probe.HTTPGet.Path != "/healthz" || probe.HTTPGet.Port.String() != "http" {
		t.Fatalf("startup probe HTTP target = %#v, want /healthz on port http", probe.HTTPGet)
	}
	if probe.PeriodSeconds != 10 || probe.FailureThreshold != 30 {
		t.Fatalf("startup probe period = %ds, failure threshold = %d, want 10s and 30", probe.PeriodSeconds, probe.FailureThreshold)
	}
}

func TestConsoleUsesConfiguredGitHubAPIURL(t *testing.T) {
	chart := Chart()
	valuesData, err := fs.ReadFile(chart, "values.yaml")
	if err != nil {
		t.Fatal(err)
	}
	var values map[string]any
	if err := yaml.Unmarshal(valuesData, &values); err != nil {
		t.Fatalf("parse values: %v", err)
	}
	values["controller"].(map[string]any)["githubAPIURL"] = "https://github.example/api/v3"
	podSpec := renderWorkloadPodSpec(t, chart, "templates/console-deployment.yaml", values)
	for _, argument := range podSpec.Containers[0].Args {
		if argument == "--github-api-url=https://github.example/api/v3" {
			return
		}
	}
	t.Fatalf("Console arguments = %#v", podSpec.Containers[0].Args)
}

func TestConsoleAnonymousWorkflowConfiguration(t *testing.T) {
	chart := Chart()
	valuesData, err := fs.ReadFile(chart, "values.yaml")
	if err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		name    string
		enabled bool
	}{
		{name: "default"},
		{name: "omitted"},
		{name: "enabled", enabled: true},
		{name: "disabled"},
	} {
		t.Run(test.name, func(t *testing.T) {
			var values map[string]any
			if err := yaml.Unmarshal(valuesData, &values); err != nil {
				t.Fatal(err)
			}
			if test.name == "omitted" {
				delete(values["console"].(map[string]any), "allowAnonymousWorkflowRuns")
			} else if test.name != "default" {
				values["console"].(map[string]any)["allowAnonymousWorkflowRuns"] = test.enabled
			}
			podSpec := renderWorkloadPodSpec(t, chart, "templates/console-deployment.yaml", values)
			found := false
			for _, argument := range podSpec.Containers[0].Args {
				if argument == "--allow-anonymous-workflow-runs=true" {
					found = true
				}
			}
			if found != test.enabled {
				t.Fatalf("Console arguments = %#v, want anonymous workflow runs = %v", podSpec.Containers[0].Args, test.enabled)
			}
		})
	}
}

func TestNamespaceScopedInstallation(t *testing.T) {
	chart := Chart()
	data, err := fs.ReadFile(chart, "values.yaml")
	if err != nil {
		t.Fatal(err)
	}
	var values map[string]any
	if err := yaml.Unmarshal(data, &values); err != nil {
		t.Fatal(err)
	}
	values["namespaceScoped"] = true
	for _, prefix := range []string{"", "console-"} {
		output := renderChartTemplate(t, chart, "templates/"+prefix+"rbac.yaml", values)
		decoder := k8syaml.NewYAMLOrJSONDecoder(bytes.NewReader(output), 4096)
		var role rbacv1.Role
		var binding rbacv1.RoleBinding
		if err := decoder.Decode(&role); err != nil {
			t.Fatal(err)
		}
		if err := decoder.Decode(&binding); err != nil {
			t.Fatal(err)
		}
		if role.Kind != "Role" || role.Namespace != "open-actions-system" || len(role.Rules) == 0 {
			t.Fatalf("unexpected Role: %#v", role)
		}
		if binding.Kind != "RoleBinding" || binding.Namespace != role.Namespace ||
			binding.RoleRef.Kind != role.Kind || binding.RoleRef.Name != role.Name ||
			len(binding.Subjects) != 1 || binding.Subjects[0].Namespace != role.Namespace {
			t.Fatalf("unexpected RoleBinding: %#v", binding)
		}
		pod := renderWorkloadPodSpec(t, chart, "templates/"+prefix+"deployment.yaml", values)
		if pod.ServiceAccountName != binding.Subjects[0].Name || !slices.Contains(pod.Containers[0].Args, "--watch-namespace="+role.Namespace) {
			t.Fatalf("unexpected scope for %s: %v", pod.ServiceAccountName, pod.Containers[0].Args)
		}
	}
}

func TestControllerEvents(t *testing.T) {
	chart := Chart()
	data, err := fs.ReadFile(chart, "values.yaml")
	if err != nil {
		t.Fatal(err)
	}
	for _, kind := range []string{"Role", "ClusterRole"} {
		for _, test := range []struct {
			name     string
			disabled bool
		}{
			{name: "default"},
			{name: "omitted"},
			{name: "disabled", disabled: true},
		} {
			t.Run(kind+"/"+test.name, func(t *testing.T) {
				var values map[string]any
				if err := yaml.Unmarshal(data, &values); err != nil {
					t.Fatal(err)
				}
				values["namespaceScoped"] = kind == "Role"
				controller := values["controller"].(map[string]any)
				if test.disabled {
					controller["eventsEnabled"] = false
				} else if test.name == "omitted" {
					delete(controller, "eventsEnabled")
				}
				args := renderWorkloadPodSpec(t, chart, "templates/deployment.yaml", values).Containers[0].Args
				if slices.Contains(args, "--events-enabled=false") != test.disabled ||
					!slices.Contains(args, "--leader-elect=true") || slices.Contains(args, "--webhook-bind-address=0") {
					t.Errorf("unexpected controller arguments: %v", args)
				}
				output := renderChartTemplate(t, chart, "templates/rbac.yaml", values)
				var role rbacv1.Role
				if err := k8syaml.NewYAMLOrJSONDecoder(bytes.NewReader(output), 4096).Decode(&role); err != nil {
					t.Fatal(err)
				}
				if role.Kind != kind {
					t.Fatalf("role kind = %s, want %s", role.Kind, kind)
				}
				var eventGroups []string
				for _, rule := range role.Rules {
					if slices.Contains(rule.Resources, "events") {
						eventGroups = append(eventGroups, rule.APIGroups...)
						if !slices.Equal(rule.Verbs, []string{"create", "patch"}) {
							t.Errorf("unexpected Event permissions: %v", rule)
						}
					}
				}
				var wantGroups []string
				if !test.disabled {
					wantGroups = []string{"", "events.k8s.io"}
				}
				if !slices.Equal(eventGroups, wantGroups) {
					t.Errorf("Event API groups = %q, want %q", eventGroups, wantGroups)
				}
				if !slices.ContainsFunc(role.Rules, func(rule rbacv1.PolicyRule) bool {
					return slices.Contains(rule.APIGroups, "coordination.k8s.io") && slices.Contains(rule.Resources, "leases") &&
						slices.Contains(rule.Verbs, "create") && slices.Contains(rule.Verbs, "update")
				}) {
					t.Error("missing Lease permissions")
				}
			})
		}
	}
}

func TestDisabledGitHubWebhook(t *testing.T) {
	chart := Chart()
	data, err := fs.ReadFile(chart, "values.yaml")
	if err != nil {
		t.Fatal(err)
	}
	var values map[string]any
	if err := yaml.Unmarshal(data, &values); err != nil {
		t.Fatal(err)
	}
	values["controller"].(map[string]any)["githubWebhookEnabled"] = false
	if service := renderChartTemplate(t, chart, "templates/service.yaml", values); len(bytes.TrimSpace(service)) != 0 {
		t.Fatalf("unexpected webhook service: %s", service)
	}
	container := renderWorkloadPodSpec(t, chart, "templates/deployment.yaml", values).Containers[0]
	if !slices.Contains(container.Args, "--webhook-bind-address=0") || slices.ContainsFunc(container.Ports, func(port corev1.ContainerPort) bool {
		return port.Name == "webhook"
	}) {
		t.Fatalf("controller arguments = %v, ports = %v", container.Args, container.Ports)
	}
}

func TestConsoleCanManageProjectValuesAcrossNamespaces(t *testing.T) {
	chart := Chart()
	data, err := fs.ReadFile(chart, "templates/console-rbac.yaml")
	if err != nil {
		t.Fatal(err)
	}
	tmpl, err := template.New("rbac").Option("missingkey=error").Parse(string(data))
	if err != nil {
		t.Fatal(err)
	}
	var output bytes.Buffer
	if err := tmpl.Execute(&output, map[string]any{
		"Release": map[string]any{"Namespace": "open-actions-system"},
		"Values":  map[string]any{"namespaceScoped": false, "console": map[string]any{"enabled": true}},
	}); err != nil {
		t.Fatal(err)
	}
	clusterRole := rbacv1.ClusterRole{}
	if err := yaml.Unmarshal(bytes.Split(output.Bytes(), []byte("---"))[0], &clusterRole); err != nil {
		t.Fatal(err)
	}
	for _, resource := range []string{"secrets", "configmaps"} {
		for _, verb := range []string{"get", "create", "update"} {
			allowed := false
			for _, rule := range clusterRole.Rules {
				if slices.Contains(rule.APIGroups, "") && slices.Contains(rule.Resources, resource) && slices.Contains(rule.Verbs, verb) && len(rule.ResourceNames) == 0 {
					allowed = true
				}
			}
			if !allowed {
				t.Fatalf("Console ClusterRole does not grant %s access to %s: %#v", verb, resource, clusterRole.Rules)
			}
		}
	}
	binding := rbacv1.ClusterRoleBinding{}
	if err := yaml.Unmarshal(bytes.Split(output.Bytes(), []byte("---"))[1], &binding); err != nil {
		t.Fatal(err)
	}
	if binding.RoleRef.Kind != "ClusterRole" || binding.RoleRef.Name != clusterRole.Name || len(binding.Subjects) != 1 || binding.Subjects[0].Kind != "ServiceAccount" || binding.Subjects[0].Name != "open-actions-console" || binding.Subjects[0].Namespace != "open-actions-system" {
		t.Fatalf("Console ClusterRoleBinding = %#v", binding)
	}
}

func TestConsoleCanWatchWorkflowRunsAndListRunners(t *testing.T) {
	chart := Chart()
	data, err := fs.ReadFile(chart, "templates/console-rbac.yaml")
	if err != nil {
		t.Fatal(err)
	}
	tmpl, err := template.New("rbac").Option("missingkey=error").Parse(string(data))
	if err != nil {
		t.Fatal(err)
	}
	var output bytes.Buffer
	if err := tmpl.Execute(&output, map[string]any{
		"Release": map[string]any{"Namespace": "open-actions-system"},
		"Values":  map[string]any{"namespaceScoped": false, "console": map[string]any{"enabled": true}},
	}); err != nil {
		t.Fatal(err)
	}
	clusterRole := rbacv1.ClusterRole{}
	if err := yaml.Unmarshal(bytes.Split(output.Bytes(), []byte("---"))[0], &clusterRole); err != nil {
		t.Fatal(err)
	}
	for resource, verb := range map[string]string{"workflowruns": "watch", "runners": "list"} {
		allowed := slices.ContainsFunc(clusterRole.Rules, func(rule rbacv1.PolicyRule) bool {
			return slices.Contains(rule.APIGroups, "actions.kelos.dev") && slices.Contains(rule.Resources, resource) &&
				slices.Contains(rule.Verbs, verb) && len(rule.ResourceNames) == 0
		})
		if !allowed {
			t.Errorf("Console ClusterRole does not grant %s access to %s: %#v", verb, resource, clusterRole.Rules)
		}
	}
}

func TestServiceTemplate(t *testing.T) {
	chart := Chart()
	valuesData, err := fs.ReadFile(chart, "values.yaml")
	if err != nil {
		t.Fatal(err)
	}

	tests := []struct {
		name      string
		configure func(map[string]any)
		wantType  corev1.ServiceType
		wantPort  int32
	}{
		{name: "defaults", configure: func(map[string]any) {}, wantType: corev1.ServiceTypeClusterIP},
		{
			name: "node port",
			configure: func(values map[string]any) {
				service := values["service"].(map[string]any)
				service["type"] = "NodePort"
				service["nodePort"] = 30082
			},
			wantType: corev1.ServiceTypeNodePort,
			wantPort: 30082,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			var testValues map[string]any
			if err := yaml.Unmarshal(valuesData, &testValues); err != nil {
				t.Fatalf("parse values: %v", err)
			}
			test.configure(testValues)

			service := renderService(t, chart, "templates/service.yaml", testValues)
			if service.Spec.Type != test.wantType {
				t.Errorf("service type = %q, want %q", service.Spec.Type, test.wantType)
			}
			if service.Spec.Ports[0].NodePort != test.wantPort {
				t.Errorf("node port = %d, want %d", service.Spec.Ports[0].NodePort, test.wantPort)
			}
		})
	}
}

func TestConsoleServiceTemplate(t *testing.T) {
	chart := Chart()
	valuesData, err := fs.ReadFile(chart, "values.yaml")
	if err != nil {
		t.Fatal(err)
	}
	var values map[string]any
	if err := yaml.Unmarshal(valuesData, &values); err != nil {
		t.Fatalf("parse values: %v", err)
	}
	serviceValues := values["console"].(map[string]any)["service"].(map[string]any)
	serviceValues["type"] = "NodePort"
	serviceValues["nodePort"] = 30083

	service := renderService(t, chart, "templates/console-service.yaml", values)
	if service.Name != "open-actions-console" || service.Spec.Type != corev1.ServiceTypeNodePort || service.Spec.Ports[0].NodePort != 30083 {
		t.Fatalf("Console Service = %#v", service)
	}
	if service.Spec.Selector["app.kubernetes.io/component"] != "console" {
		t.Fatalf("Console Service selector = %#v", service.Spec.Selector)
	}
}

func TestArtifactServicesTargetArtifactPods(t *testing.T) {
	chart := Chart()
	valuesData, err := fs.ReadFile(chart, "values.yaml")
	if err != nil {
		t.Fatal(err)
	}
	var values map[string]any
	if err := yaml.Unmarshal(valuesData, &values); err != nil {
		t.Fatalf("parse values: %v", err)
	}
	service := renderService(t, chart, "templates/artifact-service.yaml", values)
	if service.Name != "open-actions-artifacts" || service.Spec.Selector["app.kubernetes.io/component"] != "artifacts" {
		t.Fatalf("artifact Service = %#v", service)
	}
	if service.Spec.Ports[0].TargetPort.StrVal != "http" {
		t.Fatalf("artifact Service target port = %#v", service.Spec.Ports[0].TargetPort)
	}
	headless := renderService(t, chart, "templates/artifact-headless-service.yaml", values)
	if headless.Name != "open-actions-artifacts-headless" || headless.Spec.ClusterIP != corev1.ClusterIPNone {
		t.Fatalf("artifact headless Service = %#v", headless)
	}
	if headless.Spec.Selector["app.kubernetes.io/component"] != "artifacts" {
		t.Fatalf("artifact headless Service selector = %#v", headless.Spec.Selector)
	}
}

func renderService(t *testing.T, chart fs.FS, path string, values map[string]any) corev1.Service {
	t.Helper()
	data, err := fs.ReadFile(chart, path)
	if err != nil {
		t.Fatal(err)
	}
	tmpl, err := template.New("service").Option("missingkey=error").Parse(string(data))
	if err != nil {
		t.Fatalf("parse Service template: %v", err)
	}
	var output bytes.Buffer
	if err := tmpl.Execute(&output, map[string]any{
		"Release": map[string]any{"Namespace": "open-actions-system"},
		"Values":  values,
	}); err != nil {
		t.Fatalf("render Service template: %v", err)
	}
	var service corev1.Service
	if err := yaml.Unmarshal(output.Bytes(), &service); err != nil {
		t.Fatalf("parse rendered Service: %v", err)
	}
	if len(service.Spec.Ports) != 1 {
		t.Fatalf("service ports = %d, want 1", len(service.Spec.Ports))
	}
	return service
}

type workloadSpec struct {
	Replicas int32                  `json:"replicas"`
	Template corev1.PodTemplateSpec `json:"template"`
}

func renderWorkloadPodSpec(t *testing.T, chart fs.FS, path string, values map[string]any) corev1.PodSpec {
	t.Helper()
	return renderWorkload(t, chart, path, values).Template.Spec
}

func renderWorkload(t *testing.T, chart fs.FS, path string, values map[string]any) workloadSpec {
	t.Helper()
	output := renderChartTemplate(t, chart, path, values)
	var workload struct {
		Spec workloadSpec `json:"spec"`
	}
	if err := yaml.Unmarshal(output, &workload); err != nil {
		t.Fatalf("parse rendered workload: %v\n%s", err, output)
	}
	return workload.Spec
}

func renderChartTemplate(t *testing.T, chart fs.FS, path string, values map[string]any) []byte {
	t.Helper()
	data, err := fs.ReadFile(chart, path)
	if err != nil {
		t.Fatal(err)
	}
	functions := template.FuncMap{
		"dict": func(key string, value any) map[string]any { return map[string]any{key: value} },
		"set": func(values map[string]any, key string, value any) map[string]any {
			values[key] = value
			return values
		},
		"default": func(fallback, value any) any {
			if value == nil || value == "" {
				return fallback
			}
			return value
		},
		"fail":      func(message string) (string, error) { return "", errors.New(message) },
		"hasPrefix": func(prefix, value string) bool { return strings.HasPrefix(value, prefix) },
		"int64": func(value any) int64 {
			switch typed := value.(type) {
			case int:
				return int64(typed)
			case int64:
				return typed
			case float64:
				return int64(typed)
			default:
				panic(fmt.Sprintf("unsupported integer type %T", value))
			}
		},
		"nindent": func(spaces int, value string) string {
			indent := strings.Repeat(" ", spaces)
			return "\n" + indent + strings.ReplaceAll(value, "\n", "\n"+indent)
		},
		"quote": func(value any) string { return strconv.Quote(fmt.Sprint(value)) },
		"toYaml": func(value any) (string, error) {
			data, err := yaml.Marshal(value)
			return strings.TrimSuffix(string(data), "\n"), err
		},
	}
	tmpl, err := template.New(path).Option("missingkey=error").Funcs(functions).Parse(string(data))
	if err != nil {
		t.Fatalf("parse %s: %v", path, err)
	}
	var output bytes.Buffer
	if err := tmpl.Execute(&output, map[string]any{
		"Release": map[string]any{"Namespace": "open-actions-system"},
		"Values":  values,
	}); err != nil {
		t.Fatalf("render %s: %v", path, err)
	}
	return output.Bytes()
}

func assertQuantityEqual(t *testing.T, got resource.Quantity, want string) {
	t.Helper()
	wantQuantity := resource.MustParse(want)
	if !got.Equal(wantQuantity) {
		t.Errorf("resource quantity = %s, want %s", got.String(), want)
	}
}

func TestCacheWorkloadConfiguration(t *testing.T) {
	chart := Chart()
	data, err := fs.ReadFile(chart, "values.yaml")
	if err != nil {
		t.Fatal(err)
	}
	for _, enabled := range []bool{true, false} {
		var values map[string]any
		if err := yaml.Unmarshal(data, &values); err != nil {
			t.Fatal(err)
		}
		cacheValues := values["artifacts"].(map[string]any)["cache"].(map[string]any)
		cacheValues["enabled"] = enabled
		cacheValues["maxEntryBytes"] = 1024
		cacheValues["maxRepositoryBytes"] = 2048
		cacheValues["maxTotalBytes"] = 4096
		cacheValues["retentionDays"] = 3
		for _, path := range []string{"templates/deployment.yaml", "templates/artifact-workload.yaml"} {
			pod := renderWorkloadPodSpec(t, chart, path, values)
			args := pod.Containers[0].Args
			if !slices.Contains(args, fmt.Sprintf("--cache-enabled=%t", enabled)) {
				t.Fatalf("%s cache flag missing: %#v", path, args)
			}
			if path == "templates/artifact-workload.yaml" {
				for _, want := range []string{"--cache-max-entry-bytes=1024", "--cache-max-repository-bytes=2048", "--cache-max-total-bytes=4096", "--cache-retention-days=3"} {
					if !slices.Contains(args, want) {
						t.Fatalf("%s missing from %#v", want, args)
					}
				}
			}
		}
	}
}

func TestArchivedLogConfiguration(t *testing.T) {
	chart := Chart()
	data, err := fs.ReadFile(chart, "values.yaml")
	if err != nil {
		t.Fatal(err)
	}
	var values map[string]any
	if err := yaml.Unmarshal(data, &values); err != nil {
		t.Fatal(err)
	}
	artifacts := values["artifacts"].(map[string]any)
	artifacts["logRetentionDays"] = 14
	artifacts["maxLogBytes"] = 4096
	artifacts["maxLogChunks"] = 100
	artifacts["signingKeySecretName"] = "artifact-key"
	artifacts["logReadKeySecretName"] = "read-key"
	artifacts["signingKeyKey"] = "artifact-signing-key"
	artifacts["logReadKeyKey"] = "key"
	server := renderWorkloadPodSpec(t, chart, "templates/artifact-workload.yaml", values)
	for _, want := range []string{"--log-retention-days=14", "--max-log-bytes=4096", "--max-log-chunks=100"} {
		if !slices.Contains(server.Containers[0].Args, want) {
			t.Fatalf("artifact arguments = %#v", server.Containers[0].Args)
		}
	}
	console := renderWorkloadPodSpec(t, chart, "templates/console-deployment.yaml", values)
	for _, want := range []string{"--log-service-url=http://open-actions-artifacts.open-actions-system.svc", "--log-read-key-file=/var/run/secrets/open-actions-logs/read-key"} {
		if !slices.Contains(console.Containers[0].Args, want) {
			t.Fatalf("Console arguments = %#v", console.Containers[0].Args)
		}
	}
	for _, volume := range console.Volumes {
		if volume.Name == "artifact-auth" || volume.Secret != nil && volume.Secret.SecretName == "artifact-key" {
			t.Fatal("Console mounted artifact credentials")
		}
	}
	found := false
	for _, volume := range console.Volumes {
		if volume.Name == "log-read-auth" {
			found = true
			if volume.Secret == nil || volume.Secret.SecretName != "read-key" || len(volume.Secret.Items) != 1 || volume.Secret.Items[0].Key != "key" {
				t.Fatalf("Console signing key = %#v", volume.Secret)
			}
		}
	}
	if !found {
		t.Fatal("Console signing key was not mounted")
	}
	artifacts["enabled"] = false
	console = renderWorkloadPodSpec(t, chart, "templates/console-deployment.yaml", values)
	for _, argument := range console.Containers[0].Args {
		if strings.HasPrefix(argument, "--log-") {
			t.Fatalf("disabled archive argument = %q", argument)
		}
	}
	for _, volume := range console.Volumes {
		if volume.Name == "log-read-auth" {
			t.Fatal("disabled archive key is mounted")
		}
	}
}

func TestControllerWorkerArgument(t *testing.T) {
	chart := Chart()
	data, err := fs.ReadFile(chart, "values.yaml")
	if err != nil {
		t.Fatal(err)
	}
	var values map[string]any
	if err := yaml.Unmarshal(data, &values); err != nil {
		t.Fatal(err)
	}
	values["controller"].(map[string]any)["workers"] = 8
	args := renderWorkloadPodSpec(t, chart, "templates/deployment.yaml", values).Containers[0].Args
	if !slices.Contains(args, "--workers=8") {
		t.Fatalf("controller arguments = %v, want --workers=8", args)
	}
}

func TestControllerOIDC(t *testing.T) {
	chart := Chart()
	data, err := fs.ReadFile(chart, "values.yaml")
	if err != nil {
		t.Fatal(err)
	}
	var values map[string]any
	if err := yaml.Unmarshal(data, &values); err != nil {
		t.Fatal(err)
	}
	values["controller"].(map[string]any)["oidc"] = map[string]any{"issuer": "https://issuer.example", "signingKeySecretName": "oidc-key", "audiences": []string{"one", "two"}}
	spec := renderWorkloadPodSpec(t, chart, "templates/deployment.yaml", values)
	for _, arg := range []string{"--oidc-issuer=https://issuer.example", "--oidc-signing-key-file=/var/run/secrets/open-actions-oidc/signing-key", "--oidc-audience=one", "--oidc-audience=two"} {
		if !slices.Contains(spec.Containers[0].Args, arg) {
			t.Errorf("missing controller argument %s", arg)
		}
	}
	if !slices.ContainsFunc(spec.Volumes, func(v corev1.Volume) bool { return v.Name == "oidc" && v.Secret.SecretName == "oidc-key" }) {
		t.Fatal("missing OIDC signing key volume")
	}
}
