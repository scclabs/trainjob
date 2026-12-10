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

package naming

import (
	"strings"
	"testing"
)

func TestRedactSecrets(t *testing.T) {
	in := "error: Authorization: Bearer eyJhbGciOiJIUzI1NiJ9.abc " +
		"aws=AKIAIOSFODNN7EXAMPLE token=ghp_1234567890abcdefghij123456 password=mysecretpass"
	out := RedactSecrets(in)
	leaks := []string{
		"eyJhbGciOiJIUzI1NiJ9",
		"AKIAIOSFODNN7EXAMPLE",
		"ghp_1234567890abcdefghij123456",
		"mysecretpass",
	}
	for _, leaked := range leaks {
		if strings.Contains(out, leaked) {
			t.Fatalf("RedactSecrets leaked %q in %q", leaked, out)
		}
	}
	if !strings.Contains(out, "[REDACTED]") {
		t.Fatalf("expected [REDACTED] marker in %q", out)
	}
}

func FuzzValidateMountPath(f *testing.F) {
	f.Add("/data")
	f.Add("/")
	f.Add("/dev/shm")
	f.Add("/data/../etc/passwd")
	f.Add("relative/path")
	f.Fuzz(func(_ *testing.T, p string) {
		_ = ValidateMountPath(p)
		_ = ValidateSubPath(p)
		_ = RedactSecrets(p)
	})
}
