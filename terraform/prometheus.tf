locals {
  # monitoring/prometheus.yml is the single source of truth (promtool checks
  # it in CI). Terraform only replaces the raft job's targets so they follow
  # var.raft_replicas; the SLO rules derive the majority from that count.
  prometheus_base = yamldecode(file("${path.module}/../monitoring/prometheus.yml"))
  raft_targets = [
    for i in range(var.raft_replicas) :
    "raft-cluster-${i}.${kubernetes_service.raft.metadata[0].name}:${var.metrics_port}"
  ]
  prometheus_config = merge(local.prometheus_base, {
    scrape_configs = [
      for job in local.prometheus_base.scrape_configs :
      job.job_name == "raft" ? merge(job, { static_configs = [{ targets = local.raft_targets }] }) : job
    ]
  })
}

resource "kubernetes_config_map" "prometheus_config" {
  metadata {
    name      = "prometheus-config"
    namespace = kubernetes_namespace.raft.metadata[0].name
  }

  data = {
    "prometheus.yml" = yamlencode(local.prometheus_config)
  }
}

resource "kubernetes_config_map" "prometheus_rules" {
  metadata {
    name      = "prometheus-rules"
    namespace = kubernetes_namespace.raft.metadata[0].name
  }

  data = {
    "raft-slo.rules.yml" = file("${path.module}/../monitoring/rules/raft-slo.rules.yml")
  }
}

resource "kubernetes_persistent_volume_claim" "prometheus_data" {
  metadata {
    name      = "prometheus-data"
    namespace = kubernetes_namespace.raft.metadata[0].name
  }

  spec {
    access_modes = ["ReadWriteOnce"]
    resources {
      requests = {
        storage = var.prometheus_volume_size
      }
    }
  }

  # local-path binds on first use by a pod.
  wait_until_bound = false
}

resource "kubernetes_deployment" "prometheus" {
  metadata {
    name      = "prometheus"
    namespace = kubernetes_namespace.raft.metadata[0].name
  }

  spec {
    replicas = 1

    # The data volume is ReadWriteOnce: stop the old pod before the new one.
    strategy {
      type = "Recreate"
    }

    selector {
      match_labels = { app = "prometheus" }
    }

    template {
      metadata {
        labels = { app = "prometheus" }
        annotations = {
          # Restart Prometheus when its config or rules change.
          "checksum/config" = sha256(join("", [
            kubernetes_config_map.prometheus_config.data["prometheus.yml"],
            kubernetes_config_map.prometheus_rules.data["raft-slo.rules.yml"],
          ]))
        }
      }

      spec {
        security_context {
          fs_group = 65534
        }

        container {
          name  = "prometheus"
          image = var.prometheus_image
          args = [
            "--config.file=/etc/prometheus-config/prometheus.yml",
            "--storage.tsdb.path=/prometheus",
            "--storage.tsdb.retention.time=31d",
          ]

          port {
            container_port = 9090
          }

          volume_mount {
            name       = "config"
            mount_path = "/etc/prometheus-config"
          }
          volume_mount {
            name       = "rules"
            mount_path = "/etc/prometheus-rules"
          }
          volume_mount {
            name       = "data"
            mount_path = "/prometheus"
          }
        }

        volume {
          name = "config"
          config_map {
            name = kubernetes_config_map.prometheus_config.metadata[0].name
          }
        }
        volume {
          name = "rules"
          config_map {
            name = kubernetes_config_map.prometheus_rules.metadata[0].name
          }
        }
        volume {
          name = "data"
          persistent_volume_claim {
            claim_name = kubernetes_persistent_volume_claim.prometheus_data.metadata[0].name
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
