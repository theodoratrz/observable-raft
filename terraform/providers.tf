terraform {
  required_version = ">= 1.5"

  required_providers {
    kubernetes = {
      source  = "hashicorp/kubernetes"
      version = "~> 2.31"
    }
  }
}

# Talks to whatever cluster the kubeconfig points at -- e.g. k3s, which
# writes its kubeconfig to /etc/rancher/k3s/k3s.yaml by default.
provider "kubernetes" {
  config_path    = var.kubeconfig_path
  config_context = var.kube_context
}
