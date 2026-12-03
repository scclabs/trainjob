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
