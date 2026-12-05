{{/* Common helpers. */}}

{{- define "pulse.name" -}}
{{- default "pulse" .Chart.Name -}}
{{- end -}}

{{- define "pulse.fullname" -}}
{{- printf "%s-%s" .Release.Name (include "pulse.name" .) | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "pulse.labels" -}}
helm.sh/chart: {{ printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 }}
app.kubernetes.io/name: {{ include "pulse.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end -}}

{{- define "pulse.selectorLabels" -}}
app.kubernetes.io/name: {{ include "pulse.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end -}}

{{- define "pulse.serviceAccountName" -}}
{{- if .Values.serviceAccount.create -}}
{{- default (include "pulse.fullname" .) .Values.serviceAccount.name -}}
{{- else -}}
{{- default "default" .Values.serviceAccount.name -}}
{{- end -}}
{{- end -}}

{{- define "pulse.image" -}}
{{- if .image.digest -}}
{{- if not (regexMatch "^sha256:[0-9a-f]{64}$" .image.digest) -}}
{{- fail "image.digest must be a sha256 digest with 64 lowercase hex digits" -}}
{{- end -}}
{{- printf "%s@%s" .image.repository .image.digest -}}
{{- else -}}
{{- printf "%s:%s" .image.repository (default .appVersion .image.tag) -}}
{{- end -}}
{{- end -}}

{{- define "pulse.viewerServiceName" -}}
{{- printf "%s-viewer" (include "pulse.fullname" .) | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "pulse.viewerSecretName" -}}
{{- default (printf "%s-auth" (include "pulse.fullname" .)) .Values.viewer.auth.existingSecret -}}
{{- end -}}

{{/* Keep the legacy combined Secret name for managed ingest credentials so
     lookup reuses the shared token on upgrade. Never derive it from auth. */}}
{{- define "pulse.managedIngestSecretName" -}}
{{- printf "%s-viewer" (include "pulse.fullname" .) -}}
{{- end -}}

{{/* Non-empty only when we own the viewer's ingest Secret: inline bound
     tokens, or shared mode without an external Secret. */}}
{{- define "pulse.managesIngest" -}}
{{- $ingest := .Values.viewer.ingest -}}
{{- if .Values.viewer.enabled -}}
{{- if and (not $ingest.existingTokensSecret) (or $ingest.tokens (not $ingest.existingSecret)) -}}yes{{- end -}}
{{- else if and .Values.prober.enabled $ingest.token (not $ingest.existingSecret) -}}yes
{{- end -}}
{{- end -}}

{{/* Where the prober pushes: this release's viewer Service unless overridden. */}}
{{- define "pulse.ingestUrl" -}}
{{- default (printf "http://%s:%v/api/v1/ingest" (include "pulse.viewerServiceName" .) .Values.viewer.port) .Values.prober.viewerUrl -}}
{{- end -}}

{{- define "pulse.proberSecretName" -}}
{{- default (include "pulse.managedIngestSecretName" .) .Values.viewer.ingest.existingSecret -}}
{{- end -}}

{{/* Expected probers default to the chart's own prober, so MISSING means
     "the prober I deployed is not reporting" rather than "empty list". */}}
{{- define "pulse.expectedProbers" -}}
{{- if .Values.viewer.expectedProbers -}}
{{- join "," .Values.viewer.expectedProbers -}}
{{- else if and .Values.prober.enabled (gt (int .Values.prober.replicaCount) 0) -}}
{{- .Values.prober.name -}}
{{- end -}}
{{- end -}}

{{/* Fail early on a combination that corrupts history rather than warning later. */}}
{{- define "pulse.validate" -}}
{{- if not (or .Values.viewer.enabled .Values.prober.enabled) -}}
{{- fail "viewer.enabled and prober.enabled are both false: nothing to deploy" -}}
{{- end -}}
{{- if and .Values.prober.enabled (not .Values.viewer.enabled) (not .Values.prober.viewerUrl) (not .Values.prober.existingConfigMap) -}}
{{- fail "prober.viewerUrl is required when viewer.enabled=false: set the remote viewer's full ingest URL, e.g. https://pulse.example.com/api/v1/ingest" -}}
{{- end -}}
{{- if .Values.viewer.enabled -}}
{{- if and (eq .Values.viewer.store "sqlite") (gt (int .Values.viewer.replicaCount) 1) -}}
{{- fail "viewer.replicaCount must be 1 with the sqlite store: two pods writing one database corrupt history. Use store=memory (history lost on restart) or run one viewer." -}}
{{- end -}}
{{- if and .Values.viewer.persistence.enabled (eq .Values.viewer.store "memory") -}}
{{- fail "viewer.persistence.enabled is true but viewer.store is memory, which keeps nothing on disk. Set persistence.enabled=false or store=sqlite." -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{/* A managed name must never alias any externally supplied Secret, even if
     it serves a different role. Validation doesn't require cluster access. */}}
{{- define "pulse.validateSecrets" -}}
{{- $auth := .Values.viewer.auth -}}
{{- $ingest := .Values.viewer.ingest -}}
{{- $external := list $auth.existingSecret $ingest.existingSecret $ingest.existingTokensSecret -}}
{{- if and (not $auth.existingSecret) (has (include "pulse.viewerSecretName" .) $external) -}}
{{- fail "an existing Secret name collides with the chart-managed auth Secret; use a distinct external name" -}}
{{- end -}}
{{- if and (include "pulse.managesIngest" .) (has (include "pulse.managedIngestSecretName" .) $external) -}}
{{- fail "an existing Secret name collides with the chart-managed ingest Secret; use a distinct external name" -}}
{{- end -}}
{{- $chartProber := and .Values.prober.enabled (gt (int .Values.prober.replicaCount) 0) -}}
{{- if and .Values.viewer.enabled (or $ingest.tokens $ingest.existingTokensSecret) (not $ingest.existingSecret) $chartProber -}}
{{- fail "bound and file modes require viewer.ingest.existingSecret containing PULSE_INGEST_TOKEN for the chart prober, or prober.replicaCount=0" -}}
{{- end -}}
{{- if and (not .Values.viewer.enabled) $chartProber (not (or $ingest.existingSecret $ingest.token)) -}}
{{- fail "a prober-only release needs the token the remote viewer accepts: set viewer.ingest.existingSecret (key PULSE_INGEST_TOKEN) or viewer.ingest.token" -}}
{{- end -}}
{{- end -}}
