# Redshift costs least in Stockholm, and starts there at half the size that it has in Frankfurt.
locals {
  region = "eu-north-1"
}

variable "my_address" {
  description = "The one IPv4 address that Redshift lets in. `make aws-up` finds it out."
  type        = string

  validation {
    condition     = can(cidrnetmask("${var.my_address}/32"))
    error_message = "One IPv4 address is needed, such as 203.0.113.7."
  }
}

# The limits on what can be spent. In Stockholm a day of 8 is 2.99 dollars, and a month of 20 is
# 7.48. The week of the demo takes about one.
variable "rpu_hours_a_day" {
  description = "After so many RPU-hours Redshift answers nobody until the next day."
  type        = number
  default     = 8

  validation {
    condition     = var.rpu_hours_a_day >= 1 && floor(var.rpu_hours_a_day) == var.rpu_hours_a_day
    error_message = "AWS takes whole RPU-hours only, and at least one."
  }
}

variable "rpu_hours_a_month" {
  description = "After so many RPU-hours Redshift answers nobody until the next month."
  type        = number
  default     = 20

  validation {
    condition     = var.rpu_hours_a_month >= 1 && floor(var.rpu_hours_a_month) == var.rpu_hours_a_month
    error_message = "AWS takes whole RPU-hours only, and at least one."
  }
}
