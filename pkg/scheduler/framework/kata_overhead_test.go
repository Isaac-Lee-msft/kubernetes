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

package framework

import (
	"testing"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
)

// TestCalculateResourceKataSandboxPod checks the requests the scheduler counts
// for a running Kata sandbox pod: a 256Mi container request plus a 600Mi
// RuntimeClass overhead is 856Mi, although the pod-level status that a 1.37
// kubelet writes already includes the overhead.
func TestCalculateResourceKataSandboxPod(t *testing.T) {
	pod := &v1.Pod{
		Spec: v1.PodSpec{
			Overhead: v1.ResourceList{v1.ResourceMemory: resource.MustParse("600Mi")},
			Containers: []v1.Container{{
				Name: "pause",
				Resources: v1.ResourceRequirements{
					Requests: v1.ResourceList{v1.ResourceCPU: resource.MustParse("100m"), v1.ResourceMemory: resource.MustParse("256Mi")},
					Limits:   v1.ResourceList{v1.ResourceCPU: resource.MustParse("1"), v1.ResourceMemory: resource.MustParse("256Mi")},
				},
			}},
		},
		Status: v1.PodStatus{
			Phase:              v1.PodRunning,
			AllocatedResources: v1.ResourceList{v1.ResourceCPU: resource.MustParse("100m"), v1.ResourceMemory: resource.MustParse("856Mi")},
			Resources: &v1.ResourceRequirements{
				Requests: v1.ResourceList{v1.ResourceCPU: resource.MustParse("79m"), v1.ResourceMemory: resource.MustParse("856Mi")},
				Limits:   v1.ResourceList{v1.ResourceCPU: resource.MustParse("1"), v1.ResourceMemory: resource.MustParse("856Mi")},
			},
		},
	}
	podInfo := PodInfo{Pod: pod}
	got := podInfo.CalculateResource()
	if want := resource.MustParse("856Mi"); got.Resource.GetMemory() != want.Value() {
		t.Errorf("memory: got %dMi, want 856Mi", got.Resource.GetMemory()/(1024*1024))
	}
	if got.Resource.GetMilliCPU() != 100 {
		t.Errorf("cpu: got %dm, want 100m", got.Resource.GetMilliCPU())
	}
	if want := resource.MustParse("856Mi"); got.Non0Mem != want.Value() {
		t.Errorf("non-zero memory: got %dMi, want 856Mi", got.Non0Mem/(1024*1024))
	}
}
