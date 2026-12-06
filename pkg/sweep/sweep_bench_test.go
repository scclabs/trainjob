/*
Copyright 2026.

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

package sweep

import (
	"fmt"
	"testing"

	corev1 "k8s.io/api/core/v1"

	trainjobv1alpha1 "github.com/scclabs/trainjob/api/v1alpha1"
)

func BenchmarkExpandGroup(b *testing.B) {
	for _, n := range []int{100, 256} {
		b.Run(fmt.Sprintf("Trials=%d", n), func(b *testing.B) {
			vals := make([]string, n)
			for i := range n {
				vals[i] = fmt.Sprintf("v%d", i)
			}
			grp := &trainjobv1alpha1.TrainTaskGroup{
				Spec: trainjobv1alpha1.TrainTaskGroupSpec{
					Template: trainjobv1alpha1.TrainTaskSpec{
						Image:   "example/train:v1",
						Command: []string{testTrainCmd},
						Env: []corev1.EnvVar{
							{Name: "A", Value: "1"},
							{Name: "B", Value: "2"},
						},
						SharedStorage: []trainjobv1alpha1.StorageMount{
							{ClaimName: "data", MountPath: "/data"},
						},
					},
					Sweep: &trainjobv1alpha1.TrainSweepSpec{
						EnvKeys: []string{"LR"},
						Values:  map[string][]string{"LR": vals},
					},
				},
			}
			grp.Name = "sweep"

			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				trials, err := ExpandGroup(grp)
				if err != nil || len(trials) != n {
					b.Fatalf("trials=%d err=%v", len(trials), err)
				}
			}
		})
	}
	b.Run("FilteredSteadyState/Trials=256", func(b *testing.B) {
		vals := make([]string, 256)
		for i := range 256 {
			vals[i] = fmt.Sprintf("v%d", i)
		}
		grp := &trainjobv1alpha1.TrainTaskGroup{
			Spec: trainjobv1alpha1.TrainTaskGroupSpec{
				Template: trainjobv1alpha1.TrainTaskSpec{
					Image:   "example/train:v1",
					Command: []string{testTrainCmd},
					Env:     []corev1.EnvVar{{Name: "A", Value: "1"}, {Name: "B", Value: "2"}},
					SharedStorage: []trainjobv1alpha1.StorageMount{
						{ClaimName: "data", MountPath: "/data"},
					},
				},
				Sweep: &trainjobv1alpha1.TrainSweepSpec{
					EnvKeys: []string{"LR"},
					Values:  map[string][]string{"LR": vals},
				},
			},
		}
		grp.Name = "sweep"

		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			trials, err := ExpandGroupFiltered(grp, func(string) bool { return false })
			if err != nil || len(trials) != 256 {
				b.Fatalf("trials=%d err=%v", len(trials), err)
			}
		}
	})
}
