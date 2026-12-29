{{- define "kube-foundationdb.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" }}
{{- end }}

{{- define "kube-foundationdb.fullname" -}}
{{- if .Values.fullnameOverride }}
{{- .Values.fullnameOverride | trunc 63 | trimSuffix "-" }}
{{- else }}
{{- $name := default .Chart.Name .Values.nameOverride }}
{{- if contains $name .Release.Name }}
{{- .Release.Name | trunc 63 | trimSuffix "-" }}
{{- else }}
{{- printf "%s-%s" .Release.Name $name | trunc 63 | trimSuffix "-" }}
{{- end }}
{{- end }}
{{- end }}

{{- define "kube-foundationdb.selectorLabels" -}}
app.kubernetes.io/name: {{ include "kube-foundationdb.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end }}

{{- define "kube-foundationdb.labels" -}}
helm.sh/chart: {{ printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" }}
{{ include "kube-foundationdb.selectorLabels" . }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end }}

{{- define "kube-foundationdb.serviceAccountName" -}}
{{- if .Values.serviceAccount.create }}
{{- default (include "kube-foundationdb.fullname" .) .Values.serviceAccount.name }}
{{- else }}
{{- default "default" .Values.serviceAccount.name }}
{{- end }}
{{- end }}

{{- define "kube-foundationdb.image" -}}
{{- if .Values.image.digest }}
{{- printf "%s@%s" .Values.image.repository .Values.image.digest }}
{{- else }}
{{- printf "%s:%s" .Values.image.repository (default .Chart.AppVersion .Values.image.tag) }}
{{- end }}
{{- end }}

{{/* Fails the render on values that cannot work. */}}
{{- define "kube-foundationdb.validate" -}}
{{- $cf := .Values.foundationdb.clusterFile }}
{{- $sources := 0 }}
{{- if $cf.value }}{{ $sources = add1 $sources }}{{ end }}
{{- if $cf.configMap.name }}{{ $sources = add1 $sources }}{{ end }}
{{- if $cf.secret.name }}{{ $sources = add1 $sources }}{{ end }}
{{- if ne (int $sources) 1 }}
{{- fail "set exactly one of foundationdb.clusterFile.value, foundationdb.clusterFile.configMap.name and foundationdb.clusterFile.secret.name: where the FoundationDB cluster file comes from" }}
{{- end }}
{{- if not .Values.foundationdb.directory }}
{{- fail "foundationdb.directory is required: the FoundationDB directory the data lives in" }}
{{- end }}
{{- if and .Values.tls.clientCA.secretName (not .Values.tls.secretName) }}
{{- fail "tls.clientCA needs tls.secretName: client certificates are checked on a TLS listener only" }}
{{- end }}
{{- if not (has .Values.logFormat (list "plain" "json")) }}
{{- fail (printf "logFormat must be plain or json, got %q" .Values.logFormat) }}
{{- end }}
{{- if and .Values.networkPolicy.enabled (not .Values.networkPolicy.from) }}
{{- fail "networkPolicy.from is required with networkPolicy.enabled: the peers that may reach the etcd API" }}
{{- end }}
{{- end }}
