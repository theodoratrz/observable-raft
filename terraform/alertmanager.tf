# Alertmanager routes every alert to alert-sink, a stdlib-only webhook
# receiver that records arrival times (monitoring/alert_sink.py).

resource "kubernetes_config_map" "alertmanager_config" {
  metadata {
    name      = "alertmanager-config"
    namespace = kubernetes_namespace.raft.metadata[0].name
  }

  data = {
    "alertmanager.yml" = file("${path.module}/../monitoring/alertmanager.yml")
  }
}

resource "kubernetes_deployment" "alertmanager" {
  metadata {
    name      = "alertmanager"
    namespace = kubernetes_namespace.raft.metadata[0].name
  }

  spec {
    replicas = 1
    selector {
      match_labels = { app = "alertmanager" }
    }

    template {
      metadata {
        labels = { app = "alertmanager" }
        annotations = {
          "checksum/config" = sha256(kubernetes_config_map.alertmanager_config.data["alertmanager.yml"])
        }
      }

      spec {
        container {
          name  = "alertmanager"
          image = var.alertmanager_image
          args = [
            "--config.file=/etc/alertmanager/alertmanager.yml",
            "--storage.path=/alertmanager",
          ]

          port {
            container_port = 9093
          }

          volume_mount {
            name       = "config"
            mount_path = "/etc/alertmanager"
          }
        }

        volume {
          name = "config"
          config_map {
            name = kubernetes_config_map.alertmanager_config.metadata[0].name
          }
        }
      }
    }
  }
}

resource "kubernetes_service" "alertmanager" {
  metadata {
    name      = "alertmanager"
    namespace = kubernetes_namespace.raft.metadata[0].name
  }

  spec {
    selector = { app = "alertmanager" }
    port {
      port        = 9093
      target_port = 9093
    }
  }
}

resource "kubernetes_config_map" "alert_sink_script" {
  metadata {
    name      = "alert-sink-script"
    namespace = kubernetes_namespace.raft.metadata[0].name
  }

  data = {
    "alert_sink.py" = file("${path.module}/../monitoring/alert_sink.py")
  }
}

resource "kubernetes_deployment" "alert_sink" {
  metadata {
    name      = "alert-sink"
    namespace = kubernetes_namespace.raft.metadata[0].name
  }

  spec {
    replicas = 1
    selector {
      match_labels = { app = "alert-sink" }
    }

    template {
      metadata {
        labels = { app = "alert-sink" }
        annotations = {
          "checksum/script" = sha256(kubernetes_config_map.alert_sink_script.data["alert_sink.py"])
        }
      }

      spec {
        container {
          name    = "alert-sink"
          image   = var.alert_sink_image
          command = ["python", "-u", "/app/alert_sink.py", "8080"]

          port {
            container_port = 8080
          }

          readiness_probe {
            http_get {
              path = "/healthz"
              port = 8080
            }
          }

          volume_mount {
            name       = "script"
            mount_path = "/app"
          }
        }

        volume {
          name = "script"
          config_map {
            name = kubernetes_config_map.alert_sink_script.metadata[0].name
          }
        }
      }
    }
  }
}

resource "kubernetes_service" "alert_sink" {
  metadata {
    name      = "alert-sink"
    namespace = kubernetes_namespace.raft.metadata[0].name
  }

  spec {
    selector = { app = "alert-sink" }
    port {
      port        = 8080
      target_port = 8080
    }
  }
}
