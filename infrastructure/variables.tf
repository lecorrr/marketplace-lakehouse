# Everything is in Stockholm. Redshift costs least there, and an account that somebody in Europe has
# made since October 2026 may have no other region.
locals {
  region = "eu-north-1"
}

variable "engine" {
  description = "What runs SQL on the lake: athena, or redshift. An account on the Free plan has only Athena."
  type        = string
  default     = "athena"

  validation {
    condition     = contains(["athena", "redshift"], var.engine)
    error_message = "It is athena or redshift."
  }
}

variable "my_address" {
  description = "The one IPv4 address that Redshift lets in. `make aws-up` finds it out."
  type        = string
  default     = null

  validation {
    condition     = var.engine != "redshift" || can(cidrnetmask("${var.my_address}/32"))
    error_message = "One IPv4 address is needed, such as 203.0.113.7."
  }
}
