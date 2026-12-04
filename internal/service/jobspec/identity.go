package jobspec

import (
	_ "embed"
	"fmt"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

const IdentityTokenAnnotation = "devoops/jobset-identity-token"

//go:embed identity_gate.py
var identityGateScript string

// GateIdentity adds a read-only init before ckpt-init. Kueue may already admit the JobSet,
// but the Pod cannot run ckpt-init until its creation token and UID are recorded.
func GateIdentity(js *unstructured.Unstructured, token string) error {
	if token == "" {
		return fmt.Errorf("empty JobSet identity token")
	}
	ann := js.GetAnnotations()
	if ann == nil {
		ann = map[string]string{}
	}
	ann[IdentityTokenAnnotation] = token
	js.SetAnnotations(ann)
	jobs, ok, err := unstructured.NestedSlice(js.Object, "spec", "replicatedJobs")
	if err != nil || !ok || len(jobs) == 0 {
		return fmt.Errorf("missing replicatedJobs")
	}
	for _, value := range jobs {
		job, ok := value.(map[string]any)
		if !ok {
			return fmt.Errorf("invalid replicatedJob")
		}
		path := []string{"template", "spec", "template", "spec", "initContainers"}
		inits, _, err := unstructured.NestedSlice(job, path...)
		if err != nil {
			return err
		}
		var init map[string]any
		kept := make([]any, 0, len(inits))
		for _, value := range inits {
			c, ok := value.(map[string]any)
			if !ok {
				return fmt.Errorf("invalid init container")
			}
			if c["name"] == "ckpt-init" {
				init = c
			}
			if c["name"] != "jobset-identity" {
				kept = append(kept, c)
			}
		}
		if init == nil {
			return fmt.Errorf("missing ckpt-init")
		}
		envs, _, _ := unstructured.NestedSlice(init, "env")
		envs = append(envs, env("JOBSET_IDENTITY_TOKEN", token))
		gate := map[string]any{"name": "jobset-identity", "image": init["image"], "env": envs,
			"command":   []any{"python", "-c", identityGateScript},
			"resources": map[string]any{"requests": map[string]any{"cpu": "10m", "memory": "64Mi"}, "limits": map[string]any{"memory": "128Mi"}}}
		if err := unstructured.SetNestedSlice(job, append([]any{gate}, kept...), path...); err != nil {
			return err
		}
	}
	return unstructured.SetNestedSlice(js.Object, jobs, "spec", "replicatedJobs")
}
