variable "minio_server" {
  description = "MinIO server endpoint URL"
  type        = string
  default     = "127.0.0.1:9000"
}

variable "minio_access_key" {
  description = "MinIO Root User Access Key"
  type        = string
}

variable "minio_secret_key" {
  description = "MinIO Root User Secret Key"
  type        = string
  sensitive   = true
}

variable "bucket_name" {
  description = "Target bucket name for the Lakehouse architecture"
  type        = string
  default     = "lakehouse"
}