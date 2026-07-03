{{/*
Returns the PostgreSQL host
*/}}
{{- define "postgresql.host" -}}
{{- if .Values.externalPostgresql.host -}}
{{- printf .Values.externalPostgresql.host -}}
{{- else -}}
{{- printf "%s-postgresql-cluster" .Values.pgcluster.name -}}
{{- end -}}
{{- end -}}

{{/*
Returns the PostgreSQL port
*/}}
{{- define "postgresql.port" -}}
{{- if .Values.externalPostgresql.port -}}
{{- printf .Values.externalPostgresql.port -}}
{{- else -}}
5432
{{- end -}}
{{- end -}}

{{/*
Returns the PostgreSQL database
*/}}
{{- define "postgresql.database" -}}
{{- if .Values.externalPostgresql.database -}}
{{- printf .Values.externalPostgresql.database -}}
{{- else -}}
keycloak
{{- end -}}
{{- end -}}


