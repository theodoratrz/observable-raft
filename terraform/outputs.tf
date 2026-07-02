output "namespace" {
  value = kubernetes_namespace.raft.metadata[0].name
}

output "grafana_port_forward_cmd" {
  value = "kubectl -n ${var.namespace} port-forward svc/grafana 3000:3000"
}

output "grafana_nodeport_url" {
  description = "Reachable directly on any cluster node's IP without port-forwarding."
  value       = "http://<node-ip>:${var.grafana_node_port}"
}

output "prometheus_port_forward_cmd" {
  value = "kubectl -n ${var.namespace} port-forward svc/prometheus 9090:9090"
}

output "raft_client_port_forward_cmd" {
  description = "Forward one node's gRPC port locally so the Python client can reach it."
  value       = "kubectl -n ${var.namespace} port-forward raft-cluster-0 ${var.grpc_port}:${var.grpc_port}"
}
