{{/*
fullname uses the helm release name so multiple ha-controller instances
(each managing a different postgres cluster) can coexist in the same namespace.
*/}}
{{- define "ha-controller.fullname" -}}
{{- .Release.Name }}
{{- end }}

{{- define "ha-controller.namespace" -}}
{{- .Values.config.namespace }}
{{- end }}

{{/*
Ring-state ConfigMap name — scoped to the postgres cluster so two instances
don't overwrite each other's state.
*/}}
{{- define "ha-controller.ringStateCM" -}}
{{- printf "ha-ring-state-%s" .Release.Name }}
{{- end }}
