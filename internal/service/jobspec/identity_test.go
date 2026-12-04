package jobspec

import (
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"testing"
)

func TestGateIdentityRunsBeforeCkptInitAndIsReplacedOnRestart(t *testing.T) {
	js, err := Render(input(t))
	if err != nil {
		t.Fatal(err)
	}
	for _, token := range []string{"create-token", "restart-token"} {
		if err := GateIdentity(js, token); err != nil {
			t.Fatal(err)
		}
		jobs, _, _ := unstructured.NestedSlice(js.Object, "spec", "replicatedJobs")
		for _, v := range jobs {
			inits, _, _ := unstructured.NestedSlice(v.(map[string]any), "template", "spec", "template", "spec", "initContainers")
			if len(inits) != 3 || inits[0].(map[string]any)["name"] != "jobset-identity" || inits[1].(map[string]any)["name"] != "ckpt-init" {
				t.Fatal(inits)
			}
			gate := inits[0].(map[string]any)
			if envOf(gate)["JOBSET_IDENTITY_TOKEN"] != token || envOf(gate)["GENERATION"] != "1" {
				t.Fatal(gate)
			}
		}
		if js.GetAnnotations()[IdentityTokenAnnotation] != token {
			t.Fatal(js.GetAnnotations())
		}
	}
}
