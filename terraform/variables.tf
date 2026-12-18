variable "kubeconfig_path" {
  description = "Path to the kubeconfig used to reach the cluster. k3s writes its own to /etc/rancher/k3s/k3s.yaml by default."
  type        = string
  default     = "~/.kube/config"
}

variable "kube_context" {
  description = "kubeconfig context to use. Leave null to use the current context."
  type        = string
  default     = null
}

variable "namespace" {
  description = "Namespace all resources are deployed into."
  type        = string
  default     = "raft-system"
}

variable "raft_replicas" {
  description = "Number of Raft nodes (StatefulSet replicas). One gRPC node per pod."
  type        = number
  default     = 3
}

variable "raft_image" {
  description = "Container image for the Raft node. Built and imported into the cluster's runtime separately (see scripts/deploy-k3s.sh)."
  type        = string
  default     = "raft:latest"
}

variable "raft_data_volume_size" {
  description = "Size of each Raft node's PersistentVolumeClaim (term, vote and log)."
  type        = string
  default     = "1Gi"
}

variable "prometheus_image" {
  description = "Pinned so a re-run deploys the same Prometheus that produced the recorded results."
  type        = string
  default     = "prom/prometheus:v3.5.0"
}

variable "prometheus_volume_size" {
  description = "Prometheus TSDB volume; holds the 31-day retention the 30-day SLO window needs."
  type        = string
  default     = "2Gi"
}

variable "alertmanager_image" {
  type    = string
  default = "prom/alertmanager:v0.28.1"
}

variable "alert_sink_image" {
  type    = string
  default = "python:3.11.11-slim-bookworm"
}

variable "grafana_image" {
  type    = string
  default = "grafana/grafana:12.1.1"
}

variable "grpc_port" {
  type    = number
  default = 50051
}

variable "metrics_port" {
  type    = number
  default = 9090
}

variable "grafana_admin_password" {
  description = "Grafana admin password. Override via terraform.tfvars or TF_VAR_grafana_admin_password for anything beyond local demo use."
  type        = string
  default     = "admin"
  sensitive   = true
}

variable "grafana_node_port" {
  type    = number
  default = 30300
}

variable "grafana_dashboard_json_path" {
  description = "Path to the Grafana dashboard JSON, relative to this module directory."
  type        = string
  default     = "../grafana-dashboard.json"
}
