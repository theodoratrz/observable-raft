resource "kubernetes_config_map" "prometheus_config" {
  metadata {
    name      = "prometheus-config"
    namespace = kubernetes_namespace.raft.metadata[0].name
  }

  data = {
    "prometheus.yml" = yamlencode({
      global = {
        scrape_interval     = "5s"
        evaluation_interval = "5s"
      }
      scrape_configs = [
        {
          job_name = "raft"
          static_configs = [
            {
              targets = [
                for i in range(var.raft_replicas) :
                "raft-cluster-${i}.${kubernetes_service.raft.metadata[0].name}:${var.metrics_port}"
              ]
            }
          ]
        }
      ]
    })
  }
}

resource "kubernetes_deployment" "prometheus" {
  metadata {
    name      = "prometheus"
    namespace = kubernetes_namespace.raft.metadata[0].name
  }

  spec {
    replicas = 1
    selector {
      match_labels = { app = "prometheus" }
    }

    template {
      metadata {
        labels = { app = "prometheus" }
      }

      spec {
        container {
          name  = "prometheus"
          image = "prom/prometheus:latest"
          args  = ["--config.file=/etc/prometheus/prometheus.yml"]

          port {
            container_port = 9090
          }

          volume_mount {
            name       = "config"
            mount_path = "/etc/prometheus"
          }
        }

        volume {
          name = "config"
          config_map {
            name = kubernetes_config_map.prometheus_config.metadata[0].name
          }
        }
      }
    }
  }
}

resource "kubernetes_service" "prometheus" {
  metadata {
    name      = "prometheus"
    namespace = kubernetes_namespace.raft.metadata[0].name
  }

  spec {
    type     = "ClusterIP"
    selector = { app = "prometheus" }

    port {
      port        = 9090
      target_port = 9090
    }
  }
}
