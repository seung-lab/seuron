variable "project" {
  type = string
}

variable "deployment" {
  type = string

  validation {
    condition     = can(regex("^[a-z]([-a-z0-9]*[a-z0-9])?$", var.deployment))
    error_message = "The deployment name must start with a lowercase letter and contain only lowercase letters, digits and hyphens."
  }
}

variable "config_file" {
  type    = string
  default = "cloud-deployment.yaml"
}
