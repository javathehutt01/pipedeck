{{- define "pipedeck.fullname" -}}
{{- if contains .Chart.Name .Release.Name -}}
{{- .Release.Name | trunc 45 | trimSuffix "-" -}}
{{- else -}}
{{- printf "%s-%s" .Release.Name .Chart.Name | trunc 45 | trimSuffix "-" -}}
{{- end -}}
{{- end -}}

{{- define "pipedeck.selector" -}}
app.kubernetes.io/name: pipedeck
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end -}}

{{- define "pipedeck.labels" -}}
{{ include "pipedeck.selector" . }}
app.kubernetes.io/version: {{ include "pipedeck.tag" . | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
helm.sh/chart: {{ printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" }}
{{- end -}}

{{- define "pipedeck.serviceAccount" -}}
{{- default (include "pipedeck.fullname" .) .Values.serviceAccount.name -}}
{{- end -}}

{{- define "pipedeck.tag" -}}
{{- default .Chart.AppVersion .Values.image.tag -}}
{{- end -}}

{{- define "pipedeck.image" -}}
{{- if .Values.image.digest -}}
{{ .Values.image.repository }}@{{ .Values.image.digest }}
{{- else -}}
{{ .Values.image.repository }}:{{ include "pipedeck.tag" . }}
{{- end -}}
{{- end -}}

{{- define "pipedeck.secret" -}}
{{- default (include "pipedeck.fullname" .) .Values.secret.existingSecret -}}
{{- end -}}

{{- /* O que cada chave do Secret tem. Falta de algo obrigatório para a instalação aqui, com o motivo. */ -}}
{{- define "pipedeck.hasMasterKey" -}}
{{- if or .Values.secret.existingSecret .Values.secret.masterKey }}true{{ end -}}
{{- end -}}

{{- define "pipedeck.hasAdmin" -}}
{{- if .Values.secret.existingSecret -}}
{{- if .Values.secret.hasAdmin }}true{{ end -}}
{{- else if .Values.secret.adminPassword }}true{{ end -}}
{{- end -}}

{{- define "pipedeck.check" -}}
{{- $s := .Values.secret -}}
{{- if and (eq .Values.state "postgres") (not $s.existingSecret) (not (and $s.databaseUrl $s.masterKey)) -}}
{{- fail "com state=postgres, informe secret.existingSecret, ou secret.databaseUrl e secret.masterKey. Todas as réplicas precisam da mesma chave" -}}
{{- end -}}
{{- if and (eq .Values.state "sqlite") $s.databaseUrl -}}
{{- fail "secret.databaseUrl só vale com state=postgres" -}}
{{- end -}}
{{- if and (eq .Values.state "sqlite") .Values.worker.autoscaling.enabled -}}
{{- fail "worker.autoscaling precisa de state=postgres. Com sqlite existe um pod só" -}}
{{- end -}}
{{- if and $s.adminPassword (not $s.adminLogin) -}}
{{- fail "secret.adminPassword precisa de secret.adminLogin" -}}
{{- end -}}
{{- if and .Values.ingress.enabled .Values.gateway.enabled -}}
{{- fail "escolha ingress ou gateway, e não os dois" -}}
{{- end -}}
{{- if and .Values.gateway.enabled (not .Values.gateway.parentRefs) -}}
{{- fail "gateway.enabled precisa de gateway.parentRefs, com o nome do Gateway" -}}
{{- end -}}
{{- end -}}

{{- define "pipedeck.fromSecret" -}}
valueFrom:
  secretKeyRef:
    name: {{ include "pipedeck.secret" .root }}
    key: {{ .key }}
{{- end -}}

{{- /*
O pod do servidor, do worker ou dos dois juntos.
Recebe root, component (server, worker ou all), values (server ou worker) e resources.
*/ -}}
{{- define "pipedeck.pod" -}}
{{- $root := .root -}}
{{- $v := $root.Values -}}
{{- $worker := eq .component "worker" -}}
{{- $probe := ternary "metrics" "http" $worker -}}
metadata:
  labels:
    {{- include "pipedeck.labels" $root | nindent 4 }}
    app.kubernetes.io/component: {{ .component }}
  annotations:
    {{- if not $v.secret.existingSecret }}
    # Um segredo novo reinicia os pods, que só leem o Secret quando iniciam.
    checksum/secret: {{ toJson $v.secret | sha256sum }}
    {{- end }}
    {{- with .values.podAnnotations }}
    {{- toYaml . | nindent 4 }}
    {{- end }}
spec:
  serviceAccountName: {{ include "pipedeck.serviceAccount" $root }}
  # O Pipedeck não fala com a API do Kubernetes.
  automountServiceAccountToken: false
  enableServiceLinks: false
  terminationGracePeriodSeconds: {{ .values.terminationGracePeriodSeconds }}
  {{- with $v.imagePullSecrets }}
  imagePullSecrets: {{- toYaml . | nindent 4 }}
  {{- end }}
  securityContext:
    runAsNonRoot: true
    runAsUser: 65532
    runAsGroup: 65532
    fsGroup: 65532
    fsGroupChangePolicy: OnRootMismatch
    seccompProfile:
      type: RuntimeDefault
  containers:
    - name: pipedeck
      image: {{ include "pipedeck.image" $root | quote }}
      imagePullPolicy: {{ $v.image.pullPolicy }}
      {{- if ne .component "all" }}
      args: [{{ .component }}]
      {{- end }}
      securityContext:
        allowPrivilegeEscalation: false
        readOnlyRootFilesystem: true
        capabilities:
          drop: [ALL]
      ports:
        {{- if not $worker }}
        - name: http
          containerPort: 8090
        {{- end }}
        - name: metrics
          containerPort: 9090
      env:
        - name: PIPEDECK_LISTEN
          value: "0.0.0.0:8090"
        - name: PIPEDECK_METRICS_LISTEN
          value: "0.0.0.0:9090"
        - name: PIPEDECK_DATA_DIR
          value: /data
        - name: RUST_LOG
          value: {{ $v.logLevel | quote }}
        {{- if ne .component "server" }}
        - name: PIPEDECK_WORKER_CAPACITY
          value: {{ $v.worker.capacity | quote }}
        {{- end }}
        {{- if eq $v.state "postgres" }}
        - name: PIPEDECK_DATABASE_URL
          {{- include "pipedeck.fromSecret" (dict "root" $root "key" $v.secret.keys.databaseUrl) | nindent 10 }}
        {{- end }}
        {{- if include "pipedeck.hasMasterKey" $root }}
        - name: PIPEDECK_MASTER_KEY
          {{- include "pipedeck.fromSecret" (dict "root" $root "key" $v.secret.keys.masterKey) | nindent 10 }}
        {{- end }}
        {{- if and (not $worker) (include "pipedeck.hasAdmin" $root) }}
        - name: PIPEDECK_ADMIN_LOGIN
          {{- include "pipedeck.fromSecret" (dict "root" $root "key" $v.secret.keys.adminLogin) | nindent 10 }}
        - name: PIPEDECK_ADMIN_PASSWORD
          {{- include "pipedeck.fromSecret" (dict "root" $root "key" $v.secret.keys.adminPassword) | nindent 10 }}
        {{- end }}
        {{- $proxies := $v.trustedProxies }}
        {{- if and (not $proxies) (or $v.ingress.enabled $v.gateway.enabled) }}
        {{- $proxies = list "10.0.0.0/8" "172.16.0.0/12" "192.168.0.0/16" "100.64.0.0/10" "fc00::/7" }}
        {{- end }}
        {{- if and $proxies (not $worker) }}
        - name: PIPEDECK_TRUSTED_PROXIES
          value: {{ join "," $proxies | quote }}
        {{- end }}
        {{- with $v.otlpEndpoint }}
        - name: OTEL_EXPORTER_OTLP_ENDPOINT
          value: {{ . | quote }}
        {{- end }}
        {{- with $v.extraEnv }}
        {{- toYaml . | nindent 8 }}
        {{- end }}
      # A primeira partida cria as tabelas do estado. Uma versão nova pode ter migrações para rodar.
      startupProbe:
        httpGet: { path: /healthz, port: {{ $probe }} }
        periodSeconds: 2
        failureThreshold: 90
      livenessProbe:
        httpGet: { path: /healthz, port: {{ $probe }} }
        periodSeconds: 15
        timeoutSeconds: 5
        failureThreshold: 4
      readinessProbe:
        httpGet: { path: /readyz, port: {{ $probe }} }
        periodSeconds: 5
        timeoutSeconds: 5
      resources: {{- toYaml .resources | nindent 8 }}
      {{- if and (not $worker) $v.server.preStopSeconds (semverCompare ">=1.30-0" $root.Capabilities.KubeVersion.Version) }}
      lifecycle:
        preStop:
          sleep:
            seconds: {{ $v.server.preStopSeconds }}
      {{- end }}
      volumeMounts:
        - name: data
          mountPath: /data
        - name: tmp
          mountPath: /tmp
  volumes:
    - name: tmp
      emptyDir: {}
    {{- if ne .component "all" }}
    - name: data
      emptyDir: {}
    {{- end }}
  {{- with .values.nodeSelector }}
  nodeSelector: {{- toYaml . | nindent 4 }}
  {{- end }}
  {{- with .values.tolerations }}
  tolerations: {{- toYaml . | nindent 4 }}
  {{- end }}
  {{- with .values.priorityClassName }}
  priorityClassName: {{ . }}
  {{- end }}
  {{- with .values.affinity }}
  affinity: {{- toYaml . | nindent 4 }}
  {{- end }}
  {{- if ne .component "all" }}
  # Espalha as réplicas entre zonas e máquinas, quando dá.
  topologySpreadConstraints:
    {{- range tuple "topology.kubernetes.io/zone" "kubernetes.io/hostname" }}
    - maxSkew: 1
      topologyKey: {{ . }}
      whenUnsatisfiable: ScheduleAnyway
      labelSelector:
        matchLabels:
          {{- include "pipedeck.selector" $root | nindent 10 }}
          app.kubernetes.io/component: {{ $.component }}
    {{- end }}
  {{- end }}
{{- end -}}
