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

import "regexp"

var secretPatterns = []*regexp.Regexp{
	// Authorization / Bearer tokens
	regexp.MustCompile(`(?i)(bearer\s+)[A-Za-z0-9\-._~+/]+=*`),
	// AWS Access Key IDs
	regexp.MustCompile(`\b(AKIA|ASIA)[0-9A-Z]{16}\b`),
	// GitHub / OpenAI / Anthropic / common API token prefixes
	regexp.MustCompile(`\b(gh[pousr]_[A-Za-z0-9_]{20,}|sk-[A-Za-z0-9\-_]{20,})\b`),
	// Key-value assignments for common secret names
	regexp.MustCompile(`(?i)\b((?:password|passwd|secret|token|api[_-]?key|access[_-]?key)\s*[:=]\s*["']?)([^\s"',;}{]+)`),
}

// RedactSecrets masks credential-like tokens from diagnostic strings before
// storing them in status fields or exposing them via the read-only dashboard.
func RedactSecrets(s string) string {
	if s == "" {
		return s
	}
	out := secretPatterns[0].ReplaceAllString(s, "${1}[REDACTED]")
	out = secretPatterns[1].ReplaceAllString(out, "[REDACTED]")
	out = secretPatterns[2].ReplaceAllString(out, "[REDACTED]")
	out = secretPatterns[3].ReplaceAllString(out, "${1}[REDACTED]")
	return out
}
