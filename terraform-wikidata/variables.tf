variable "aws_region" {
  type    = string
  default = "eu-central-1"
}

variable "aws_profile" {
  type    = string
  default = "default"
}

variable "instance_type" {
  type    = string
  default = "c7i.2xlarge"
}

variable "root_volume_size" {
  type    = number
  default = 40
}

variable "data_volume_size" {
  type    = number
  default = 300
}

variable "subnet_id" {
  type    = string
  default = "subnet-0299c7c0b2a6705ee"
}

variable "public_key_path" {
  type    = string
  default = "/home/mohammad/.ssh/wikidata-ec2.pub"
}

variable "ssh_allowed_cidr" {
  type = string
}

variable "bucket_name" {
  type    = string
  default = "dump-download-wikimedia-bucket"
}

variable "wikidata_key" {
  type    = string
  default = "raw/wikidata/latest-all.json.bz2"
}

variable "candidate_prefix" {
  type    = string
  default = "processed/wikidata/nl/wikipedia-candidates-20261001/candidate-pairs/"
}

variable "output_prefix" {
  type    = string
  default = "processed/wikidata/nl/wikidata-relationships-20261001-v2/"
}
