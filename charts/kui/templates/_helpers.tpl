{{- define "kui.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" }}
{{- end }}

{{- define "kui.fullname" -}}
{{- if .Values.fullnameOverride }}
{{- .Values.fullnameOverride | trunc 63 | trimSuffix "-" }}
{{- else if contains (include "kui.name" .) .Release.Name }}
{{- .Release.Name | trunc 63 | trimSuffix "-" }}
{{- else }}
{{- printf "%s-%s" .Release.Name (include "kui.name" .) | trunc 63 | trimSuffix "-" }}
{{- end }}
{{- end }}

{{- define "kui.selectorLabels" -}}
app.kubernetes.io/name: {{ include "kui.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end }}

{{- define "kui.labels" -}}
helm.sh/chart: {{ printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" }}
{{ include "kui.selectorLabels" . }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end }}

{{- define "kui.ldapSecretName" -}}
{{- .Values.ldap.existingSecret | default (printf "%s-ldap" (include "kui.fullname" .)) }}
{{- end }}

{{- define "kui.ssoSecretName" -}}
{{- .Values.sso.existingSecret | default (printf "%s-sso" (include "kui.fullname" .)) }}
{{- end }}

{{/* The config file; secrets are referenced as ${VAR} and come from env. */}}
{{- define "kui.config" -}}
listen: ":8080"
clusters:
  {{- required "at least one cluster is required in .Values.clusters" .Values.clusters | toYaml | nindent 2 }}
access:
  {{- .Values.access | toYaml | nindent 2 }}
masking:
  {{- .Values.masking | toYaml | nindent 2 }}
metrics:
  disabled: {{ .Values.metrics.disabled }}
  interval: {{ .Values.metrics.interval }}
  history: {{ .Values.metrics.history }}
  {{- if .Values.metrics.prometheus.enabled }}
  prometheusListen: ":{{ .Values.metrics.prometheus.port }}"
  {{- end }}
{{- with .Values.serdes }}
serdes:
  {{- toYaml . | nindent 2 }}
{{- end }}
{{- with .Values.addons }}
addons:
  {{- toYaml . | nindent 2 }}
{{- end }}
{{- if gt (len (compact (list .Values.sso.enabled .Values.ldap.enabled .Values.proxyAuth.enabled))) 1 }}
{{- fail "enable one of sso, ldap and proxyAuth" }}
{{- end }}
{{- if .Values.proxyAuth.enabled }}
auth:
  proxy:
    {{- omit .Values.proxyAuth "enabled" | toYaml | nindent 4 }}
{{- end }}
{{- if .Values.ldap.enabled }}
auth:
  sessionSecret: ${KUI_SESSION_SECRET}
  sessionTTL: {{ .Values.ldap.sessionTTL }}
  ldap:
    {{- omit .Values.ldap "enabled" "existingSecret" "bindPassword" "sessionTTL" | toYaml | nindent 4 }}
    bindPassword: ${KUI_LDAP_BIND_PASSWORD}
{{- end }}
{{- if .Values.sso.enabled }}
auth:
  sessionSecret: ${KUI_SESSION_SECRET}
  sessionTTL: {{ .Values.sso.sessionTTL }}
  oidc:
    issuerURL: {{ required "sso.issuerURL is required" .Values.sso.issuerURL | quote }}
    clientID: {{ required "sso.clientID is required" .Values.sso.clientID | quote }}
    clientSecret: ${KUI_OIDC_CLIENT_SECRET}
    redirectURL: {{ required "sso.redirectURL is required" .Values.sso.redirectURL | quote }}
    scopes: {{ .Values.sso.scopes | toJson }}
    allowedEmails: {{ .Values.sso.allowedEmails | toJson }}
    allowedEmailDomains: {{ .Values.sso.allowedEmailDomains | toJson }}
    allowedGroups: {{ .Values.sso.allowedGroups | toJson }}
    groupsClaim: {{ .Values.sso.groupsClaim | quote }}
    insecureSkipEmailVerified: {{ .Values.sso.insecureSkipEmailVerified }}
    keepTokens: {{ .Values.sso.keepTokens }}
{{- end }}
{{- end }}
