#!/usr/bin/env bash
set -euo pipefail

src="config/rbac/role.yaml"
dst="charts/trainjob/templates/rbac.yaml"

# Regenerate the ClusterRole rules section of charts/trainjob/templates/rbac.yaml
# from controller-gen's config/rbac/role.yaml so RBAC never drifts.
rules="$(sed -n '/^rules:/,$p' "$src" | tail -n +2 | sed 's/^/  /')"

{
  cat <<'EOF'
{{- if .Values.rbac.create }}
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRole
metadata:
  name: {{ printf "%s-manager" (include "trainjob.fullname" .) | trunc 63 | trimSuffix "-" }}
  labels:
    {{- include "trainjob.labels" . | nindent 4 }}
rules:
EOF
  printf '%s\n' "$rules"
  sed -n '/^---$/,$p' "$dst"
} > "${dst}.tmp"
mv "${dst}.tmp" "$dst"

# The metrics endpoint authenticates requests with TokenReview/SubjectAccessReview.
# The kustomize install grants those through config/rbac/metrics_auth_role.yaml;
# mirror the same rules into a separate chart ClusterRole so Helm installs can
# scrape metrics with authn/authz enabled.
metrics_src="config/rbac/metrics_auth_role.yaml"
metrics_dst="charts/trainjob/templates/metrics-auth-rbac.yaml"
metrics_rules="$(sed -n '/^rules:/,$p' "$metrics_src" | tail -n +2 | sed 's/^/  /')"

{
  cat <<'EOF'
{{- if .Values.rbac.create }}
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRole
metadata:
  name: {{ printf "%s-metrics-auth" (include "trainjob.fullname" .) | trunc 63 | trimSuffix "-" }}
  labels:
    {{- include "trainjob.labels" . | nindent 4 }}
rules:
EOF
  printf '%s\n' "$metrics_rules"
  cat <<'EOF'
---
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRoleBinding
metadata:
  name: {{ printf "%s-metrics-auth" (include "trainjob.fullname" .) | trunc 63 | trimSuffix "-" }}
  labels:
    {{- include "trainjob.labels" . | nindent 4 }}
roleRef:
  apiGroup: rbac.authorization.k8s.io
  kind: ClusterRole
  name: {{ printf "%s-metrics-auth" (include "trainjob.fullname" .) | trunc 63 | trimSuffix "-" }}
subjects:
  - kind: ServiceAccount
    name: {{ include "trainjob.serviceAccountName" . }}
    namespace: {{ .Release.Namespace }}
{{- end }}
EOF
} > "${metrics_dst}.tmp"
mv "${metrics_dst}.tmp" "$metrics_dst"
