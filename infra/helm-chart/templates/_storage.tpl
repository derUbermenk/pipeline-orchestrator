{{/*
Volume source for a PersistentVolume, chosen by sera.storage.type.

Call it from inside a PV spec:
  {{- include "sera.pvSource" (dict "type" $type "vol" $vol) | nindent 2 }}

  type: "hostPath" -> a folder on the node (local kind)
  type: "efs"      -> an EFS file system or access point (prod on EKS)
  vol:  one of the sera.storage.<volume> maps (pipelines, logs)
*/}}
{{- define "sera.pvSource" -}}
{{- if eq .type "hostPath" -}}
hostPath:
  path: {{ required "sera.storage.<volume>.hostPath is required when sera.storage.type is hostPath" .vol.hostPath | quote }}
  type: DirectoryOrCreate
{{- else if eq .type "efs" -}}
csi:
  driver: efs.csi.aws.com
  volumeHandle: {{ required "sera.storage.<volume>.efsVolumeHandle is required when sera.storage.type is efs" .vol.efsVolumeHandle | quote }}
{{- else -}}
{{- fail (printf "sera.storage.type must be hostPath or efs, got %q" .type) -}}
{{- end -}}
{{- end -}}
