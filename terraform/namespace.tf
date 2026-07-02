resource "kubernetes_namespace" "raft" {
  metadata {
    name = var.namespace
  }
}
