package repository

import (
	"errors"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	k8stesting "k8s.io/client-go/testing"

	"github.com/DevOops-Team/Backend/internal/model"
)

func TestKubeSubmitReturnsTheServerUIDAndExistingObjectOnRetry(t *testing.T) {
	dyn, k := stopClient()
	// Fake tracker doesn't assign UID, so emulate the apiserver's create response explicitly.
	dyn.PrependReactor("create", "jobsets", func(a k8stesting.Action) (bool, runtime.Object, error) {
		obj := a.(k8stesting.CreateAction).GetObject().(*unstructured.Unstructured).DeepCopy()
		obj.SetUID("server-generated-uid")
		err := dyn.Tracker().Create(JobSetGVR, obj, "training")
		return true, obj, err
	})
	first, err := k.Submit(t.Context(), jobset("job-aa-g0001", "aa"))
	if err != nil || first.GetUID() != "server-generated-uid" {
		t.Fatalf("created %v %v", first, err)
	}
	again, err := k.Submit(t.Context(), jobset("job-aa-g0001", "aa"))
	if !errors.Is(err, model.ErrAlreadyExists) || again.GetUID() != first.GetUID() {
		t.Fatalf("retry %v %v", again, err)
	}
}
