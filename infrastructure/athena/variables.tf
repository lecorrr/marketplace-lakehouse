variable "bucket" {
  description = "The lake's."
  type        = object({ name = string, arn = string })
}

variable "answers" {
  description = "The folder in it for what Athena answers."
  type        = string
}

variable "glue" {
  description = "How the names of everything in Glue begin."
  type        = string
}

variable "role" {
  description = "The platform's, by its name."
  type        = string
}
