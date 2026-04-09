# AWS Infrastructure for Maritime IUU Big Data Pipeline
# This Terraform config provisions the core components for processing petabytes of AIS/SAR data.

terraform {
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.0"
    }
  }
}

provider "aws" {
  region = "us-east-1"
}

# --- 1. Storage: S3 Data Lake (Delta Lake / Iceberg) ---

resource "aws_s3_bucket" "datalake" {
  bucket = "maritime-iuu-datalake-production"
}

resource "aws_s3_bucket_versioning" "datalake_versioning" {
  bucket = aws_s3_bucket.datalake.id
  versioning_configuration {
    status = "Enabled"
  }
}

# Separate prefixes for Bronze, Silver, Gold layers
resource "aws_s3_object" "bronze_layer" {
  bucket = aws_s3_bucket.datalake.id
  key    = "bronze/"
}
resource "aws_s3_object" "silver_layer" {
  bucket = aws_s3_bucket.datalake.id
  key    = "silver/"
}
resource "aws_s3_object" "gold_layer" {
  bucket = aws_s3_bucket.datalake.id
  key    = "gold/"
}

# --- 2. Ingestion: Managed Streaming for Kafka (MSK) for Real-Time AIS ---

resource "aws_msk_cluster" "ais_stream" {
  cluster_name           = "ais-ingestion-cluster"
  kafka_version          = "3.5.1"
  number_of_broker_nodes = 3

  broker_node_group_info {
    instance_type = "kafka.m5.large"
    client_subnets = [
      "subnet-xxxxxx1", # Subnets would be populated from VPC config
      "subnet-xxxxxx2",
      "subnet-xxxxxx3"
    ]
    security_groups = ["sg-xxxxxxx"]
  }

  encryption_info {
    encryption_in_transit {
      client_broker = "TLS"
    }
  }
}

# --- 3. Processing: EMR Serverless (for PySpark Streaming & Batch Analytics) ---

resource "aws_emrserverless_application" "spark_processing" {
  name          = "maritime-pyspark-processor"
  release_label = "emr-6.14.0"
  type          = "SPARK"

  network_configuration {
    subnet_ids = ["subnet-xxxxxx1", "subnet-xxxxxx2"]
    security_group_ids = ["sg-xxxxxxx"]
  }

  initial_capacity {
    initial_capacity_type = "Executor"
    initial_capacity_config {
      worker_count = 10
      worker_configuration {
        cpu    = "4 vCPU"
        memory = "16 GB"
      }
    }
  }
  
  maximum_capacity {
    cpu    = "400 vCPU" # Scale heavily for petabytes of data
    memory = "1600 GB"
  }
}

# --- 4. Analytics Catalog: AWS Glue ---

resource "aws_glue_catalog_database" "maritime_db" {
  name = "maritime_analytics"
}

# Example Glue Table for detected dark activity (Gold layer)
resource "aws_glue_catalog_table" "dark_ships" {
  name          = "dark_ships_alerts"
  database_name = aws_glue_catalog_database.maritime_db.name
  table_type    = "EXTERNAL_TABLE"
  
  parameters = {
    EXTERNAL              = "TRUE"
    "parquet.compression" = "SNAPPY"
  }

  storage_descriptor {
    location      = "s3://${aws_s3_bucket.datalake.bucket}/gold/dark_ships/"
    input_format  = "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat"
    output_format = "org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat"

    columns {
      name = "mmsi"
      type = "string"
    }
    columns {
      name = "last_seen_timestamp"
      type = "timestamp"
    }
  }
}
