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

package resource

import (
	"testing"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
)

// kataSandboxPod is a running Kata sandbox pod as a 1.37 kubelet reports it:
// one container with a 256Mi memory request and limit, a RuntimeClass
// overhead of 600Mi, and pod-level status that includes the overhead
// (856Mi), with the CPU request read back from the cgroup.
func kataSandboxPod() *v1.Pod {
	return &v1.Pod{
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
			ContainerStatuses: []v1.ContainerStatus{{
				Name:               "pause",
				AllocatedResources: v1.ResourceList{v1.ResourceCPU: resource.MustParse("100m"), v1.ResourceMemory: resource.MustParse("256Mi")},
				Resources: &v1.ResourceRequirements{
					Requests: v1.ResourceList{v1.ResourceCPU: resource.MustParse("100m"), v1.ResourceMemory: resource.MustParse("256Mi")},
					Limits:   v1.ResourceList{v1.ResourceCPU: resource.MustParse("1"), v1.ResourceMemory: resource.MustParse("256Mi")},
				},
			}},
		},
	}
}

// TestKataSandboxPodOverheadCountedOnce checks that the RuntimeClass overhead
// of a running Kata pod counts once: 256Mi + 600Mi = 856Mi, not 1456Mi.
func TestKataSandboxPodOverheadCountedOnce(t *testing.T) {
	statusOpts := PodResourcesOptions{UseStatusResources: true, InPlacePodLevelResourcesVerticalScalingEnabled: true}
	for _, tc := range []struct {
		name string
		got  v1.ResourceList
		want v1.ResourceList
	}{
		{
			name: "PodRequests with status, as the scheduler and the kubelet admission compute it",
			got:  PodRequests(kataSandboxPod(), statusOpts),
			want: v1.ResourceList{v1.ResourceCPU: resource.MustParse("100m"), v1.ResourceMemory: resource.MustParse("856Mi")},
		},
		{
			name: "PodRequests with status, without overhead",
			got:  PodRequests(kataSandboxPod(), PodResourcesOptions{UseStatusResources: true, InPlacePodLevelResourcesVerticalScalingEnabled: true, ExcludeOverhead: true}),
			want: v1.ResourceList{v1.ResourceCPU: resource.MustParse("100m"), v1.ResourceMemory: resource.MustParse("256Mi")},
		},
		{
			name: "PodRequests from the spec",
			got:  PodRequests(kataSandboxPod(), PodResourcesOptions{}),
			want: v1.ResourceList{v1.ResourceCPU: resource.MustParse("100m"), v1.ResourceMemory: resource.MustParse("856Mi")},
		},
		{
			name: "AggregateContainerRequests with status",
			got:  AggregateContainerRequests(kataSandboxPod(), statusOpts),
			want: v1.ResourceList{v1.ResourceCPU: resource.MustParse("100m"), v1.ResourceMemory: resource.MustParse("256Mi")},
		},
		{
			name: "PodLimits with status",
			got:  PodLimits(kataSandboxPod(), statusOpts),
			want: v1.ResourceList{v1.ResourceCPU: resource.MustParse("1"), v1.ResourceMemory: resource.MustParse("856Mi")},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for name, want := range tc.want {
				got := tc.got[name]
				if got.Cmp(want) != 0 {
					t.Errorf("%s: got %s, want %s", name, got.String(), want.String())
				}
			}
			if len(tc.got) != len(tc.want) {
				t.Errorf("got %v, want %v", tc.got, tc.want)
			}
		})
	}
}
