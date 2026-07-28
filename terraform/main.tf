terraform {
  required_providers {
    minio = {
      source  = "aminueza/minio"
      version = "~> 2.0"
    }
  }
}

# Configure MinIO Provider
provider "minio" {
  minio_server   = var.minio_server
  minio_user     = var.minio_access_key
  minio_password = var.minio_secret_key
  minio_ssl      = false
}

# 1. Create the primary Lakehouse bucket
resource "minio_s3_bucket" "lakehouse" {
  bucket = var.bucket_name
  acl    = "private"
}