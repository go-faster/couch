{{- define "couch-operator.serviceAccount" -}}
{{- if .Values.serviceAccount.create -}}
{{- default .Release.Name .Values.serviceAccount.name -}}
{{- else -}}
{{- required "serviceAccount.name is required when serviceAccount.create is false" .Values.serviceAccount.name -}}
{{- end -}}
{{- end -}}

{{- define "couch-operator.image" -}}
{{- $image := .Values.image -}}
{{- if and $image.tag $image.digest -}}
{{- fail "set either image.tag or image.digest" -}}
{{- else if $image.digest -}}
{{- if not (regexMatch "^sha256:[a-f0-9]{64}$" $image.digest) -}}
{{- fail "image.digest must be a SHA-256 digest" -}}
{{- end -}}
{{- printf "%s@%s" $image.repository $image.digest -}}
{{- else -}}
{{- $tag := required "set image.tag or image.digest" (default .Chart.AppVersion $image.tag) -}}
{{- if or (eq $tag "latest") (not (regexMatch "^[a-zA-Z0-9_][a-zA-Z0-9_.-]{0,127}$" $tag)) -}}
{{- fail "image.tag must be a versioned OCI tag" -}}
{{- end -}}
{{- printf "%s:%s" $image.repository $tag -}}
{{- end -}}
{{- end -}}

{{- define "couch-operator.selector" -}}
app.kubernetes.io/name: couch-operator
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end -}}
