/*
Copyright 2026 The Kubernetes Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package lifecycle

import (
	"context"
	"fmt"
	"testing"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	schedulerframework "k8s.io/kubernetes/pkg/scheduler/framework"
)

// kataPod returns a Kata sandbox pod: one container with a 256Mi memory
// request and limit and a RuntimeClass overhead of 600Mi. A running pod has
// the pod-level status that a 1.37 kubelet writes, which includes the
// overhead (856Mi).
func kataPod(name string, running bool) *v1.Pod {
	pod := &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "ns", UID: types.UID("uid-" + name)},
		Spec: v1.PodSpec{
			NodeName: "kata-node",
			Overhead: v1.ResourceList{v1.ResourceMemory: resource.MustParse("600Mi")},
			Containers: []v1.Container{{
				Name: "pause",
				Resources: v1.ResourceRequirements{
					Requests: v1.ResourceList{v1.ResourceCPU: resource.MustParse("100m"), v1.ResourceMemory: resource.MustParse("256Mi")},
					Limits:   v1.ResourceList{v1.ResourceCPU: resource.MustParse("1"), v1.ResourceMemory: resource.MustParse("256Mi")},
				},
			}},
		},
	}
	if running {
		pod.Status = v1.PodStatus{
			Phase:              v1.PodRunning,
			AllocatedResources: v1.ResourceList{v1.ResourceCPU: resource.MustParse("100m"), v1.ResourceMemory: resource.MustParse("856Mi")},
			Resources: &v1.ResourceRequirements{
				Requests: v1.ResourceList{v1.ResourceCPU: resource.MustParse("79m"), v1.ResourceMemory: resource.MustParse("856Mi")},
				Limits:   v1.ResourceList{v1.ResourceCPU: resource.MustParse("1"), v1.ResourceMemory: resource.MustParse("856Mi")},
			},
		}
	}
	return pod
}

// TestAdmitKataPodsOverheadCountedOnce admits a Kata pod on a node whose
// running Kata pods use 20 x 856Mi of 20Gi. Counting their overhead twice
// (20 x 1456Mi) would reject it with OutOfmemory.
func TestAdmitKataPodsOverheadCountedOnce(t *testing.T) {
	node := &v1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "kata-node"},
		Status: v1.NodeStatus{
			Capacity:    v1.ResourceList{v1.ResourceCPU: resource.MustParse("32"), v1.ResourceMemory: resource.MustParse("20Gi"), v1.ResourcePods: resource.MustParse("250")},
			Allocatable: v1.ResourceList{v1.ResourceCPU: resource.MustParse("32"), v1.ResourceMemory: resource.MustParse("20Gi"), v1.ResourcePods: resource.MustParse("250")},
		},
	}
	var running []*v1.Pod
	for i := range 20 {
		running = append(running, kataPod(fmt.Sprintf("running-%d", i), true))
	}

	nodeInfo := schedulerframework.NewNodeInfo(running...)
	requested := nodeInfo.GetRequested().GetMemory()
	if want := 20 * 856 * int64(1024*1024); requested != want {
		t.Errorf("requested memory of 20 running Kata pods: got %dMi, want %dMi", requested/(1024*1024), want/(1024*1024))
	}

	handler := NewPredicateAdmitHandler(
		func(context.Context, bool) (*v1.Node, error) { return node, nil },
		NewAdmissionFailureHandlerStub(),
		func(*schedulerframework.NodeInfo, *PodAdmitAttributes) error { return nil },
	)
	result := handler.Admit(context.Background(), &PodAdmitAttributes{Pod: kataPod("new", false), OtherPods: running, Operation: AddOperation})
	if !result.Admit {
		t.Errorf("Kata pod rejected: reason %q, message %q", result.Reason, result.Message)
	}
}
