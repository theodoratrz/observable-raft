# Headless Service: gives each StatefulSet pod a stable per-pod DNS name
# ("raft-cluster-0.raft.<namespace>.svc.cluster.local", etc.), which is how
# entrypoint.sh builds the RAFT_PEERS list inside each container.
resource "kubernetes_service" "raft" {
  metadata {
    name      = "raft"
    namespace = kubernetes_namespace.raft.metadata[0].name
    labels    = { app = "raft" }
  }

  spec {
    cluster_ip = "None"
    selector   = { app = "raft" }

    port {
      name        = "grpc"
      port        = var.grpc_port
      target_port = "grpc"
    }
    port {
      name        = "metrics"
      port        = var.metrics_port
      target_port = "metrics"
    }
  }
}

resource "kubernetes_stateful_set" "raft" {
  metadata {
    name      = "raft-cluster"
    namespace = kubernetes_namespace.raft.metadata[0].name
  }

  spec {
    service_name = kubernetes_service.raft.metadata[0].name
    replicas     = var.raft_replicas

    selector {
      match_labels = { app = "raft" }
    }

    template {
      metadata {
        labels = { app = "raft" }
      }

      spec {
        container {
          name              = "raft"
          image             = var.raft_image
          image_pull_policy = "Never" # local image, loaded via `k3s ctr images import` / `k3d image import`

          port {
            name           = "grpc"
            container_port = var.grpc_port
          }
          port {
            name           = "metrics"
            container_port = var.metrics_port
          }

          env {
            name  = "RUST_LOG"
            value = "info"
          }
          # Consumed by entrypoint.sh to derive RAFT_NODE_ID (from the pod
          # ordinal) and RAFT_PEERS (this Service's per-pod DNS names).
          env {
            name  = "RAFT_REPLICAS"
            value = tostring(var.raft_replicas)
          }
          env {
            name  = "RAFT_SERVICE_NAME"
            value = kubernetes_service.raft.metadata[0].name
          }
          env {
            name  = "RAFT_NAMESPACE"
            value = var.namespace
          }
          env {
            name  = "RAFT_PORT"
            value = tostring(var.grpc_port)
          }
          env {
            name  = "RAFT_METRICS_PORT"
            value = tostring(var.metrics_port)
          }
          env {
            name  = "RAFT_STATEFULSET_NAME"
            value = "raft-cluster"
          }
          # term, votedFor and the log are fsync'd here; survives pod restarts.
          env {
            name  = "RAFT_DATA_DIR"
            value = "/data"
          }

          volume_mount {
            name       = "raft-data"
            mount_path = "/data"
          }

          resources {
            requests = {
              cpu    = "100m"
              memory = "64Mi"
            }
            limits = {
              cpu    = "500m"
              memory = "128Mi"
            }
          }

          liveness_probe {
            tcp_socket {
              port = "grpc"
            }
            initial_delay_seconds = 10
            period_seconds        = 10
          }

          readiness_probe {
            tcp_socket {
              port = "grpc"
            }
            initial_delay_seconds = 5
            period_seconds        = 10
          }
        }
      }
    }

    volume_claim_template {
      metadata {
        name = "raft-data"
      }
      spec {
        access_modes = ["ReadWriteOnce"]
        resources {
          requests = {
            storage = var.raft_data_volume_size
          }
        }
      }
    }
  }
}
