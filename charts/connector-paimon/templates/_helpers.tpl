{{- define "connector-paimon.name" -}}
{{- if eq .Chart.Name "paimon" -}}
  {{- $full := printf "%s-connector-paimon" .Release.Namespace -}}
  {{- if gt (len $full) 53 -}}
    {{- printf "%s-%s" ($full | trunc 40 | trimSuffix "-") (sha256sum $full | trunc 12) -}}
  {{- else -}}
    {{- $full -}}
  {{- end -}}
{{- else -}}
  {{- printf "%s-%s" .Release.Namespace .Release.Name | trunc 53 | trimSuffix "-" -}}
{{- end -}}
{{- end -}}
{{- define "connector-paimon.settings" -}}
{{- $runtime := required "runtimeImage must be pinned by digest" .Values.runtimeImage -}}
{{- if not (regexMatch "@sha256:[a-f0-9]{64}$" $runtime) -}}{{ fail "runtimeImage must be pinned by digest" }}{{- end -}}
{{- $digest := required "descriptorDigest is required" .Values.descriptorDigest -}}
{{- if not (regexMatch "^sha256:[a-f0-9]{64}$" $digest) -}}{{ fail "descriptorDigest must be a lowercase SHA-256 digest" }}{{- end -}}
{{- $settings := dict "release" .Chart.AppVersion "workspaceRbacBindings" (.Values.workspaceRbacBindings | default (list)) "runtimeImage" $runtime "descriptorDigest" $digest "runtimeServiceAccountName" .Values.runtimeServiceAccountName "runtimeNodeSelector" .Values.runtimeNodeSelector "runtimeTolerations" .Values.runtimeTolerations "replicas" .Values.replicas "partitionConcurrency" .Values.partitionConcurrency "controlConcurrency" .Values.controlConcurrency "maxAttemptSeconds" .Values.maxAttemptSeconds "cleanupGraceSeconds" .Values.cleanupGraceSeconds "egress" .Values.egress "providerConfig" (dict "catalogEndpointPolicies" .Values.catalogEndpointPolicies) "resources" .Values.runtimeResources -}}
{{- with .Values.runtimeArtifactCredentialsSecretName -}}
{{- if not (and $.Values.protectRuntimeRoots (regexMatch "^prokrust-connector-runtime-artifact-[a-z0-9]([-a-z0-9]*[a-z0-9])?$" .) (le (len .) 63)) -}}
{{- fail "runtimeArtifactCredentialsSecretName requires protected prokrust-connector-runtime-artifact-* Secret" -}}
{{- end -}}
{{- $_ := set $settings "runtimeArtifactCredentialsSecretName" . -}}
{{- end -}}
{{- with .Values.runtimeArtifactCredentialsProjectionUsername -}}
{{- if not (and $.Values.runtimeArtifactCredentialsSecretName (regexMatch "^system:serviceaccount:[a-z0-9][-a-z0-9]*:[a-z0-9][-a-z0-9]*$" .)) -}}
{{- fail "runtimeArtifactCredentialsProjectionUsername requires an exact ServiceAccount and artifact Secret" -}}
{{- end -}}
{{- end -}}
{{- $settings | toJson -}}
{{- end -}}
