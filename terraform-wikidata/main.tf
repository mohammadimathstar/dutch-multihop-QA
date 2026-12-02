terraform {
  required_version = ">= 1.5.0"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 6.0"
    }
  }
}

provider "aws" {
  region  = var.aws_region
  profile = var.aws_profile

  default_tags {
    tags = {
      Project   = "dutch-multihop-qa"
      Component = "wikidata-extraction"
      ManagedBy = "Terraform"
    }
  }
}

data "aws_vpc" "default" {
  default = true
}

data "aws_subnet" "selected" {
  id = var.subnet_id
}

data "aws_ami" "ubuntu" {
  most_recent = true
  owners      = ["099720109477"]

  filter {
    name   = "name"
    values = ["ubuntu/images/hvm-ssd-gp3/ubuntu-noble-24.04-amd64-server-*"]
  }

  filter {
    name   = "architecture"
    values = ["x86_64"]
  }

  filter {
    name   = "virtualization-type"
    values = ["hvm"]
  }
}

resource "aws_key_pair" "wikidata" {
  key_name   = "wikidata-ec2-key"
  public_key = file(var.public_key_path)
}

resource "aws_security_group" "wikidata" {
  name_prefix = "wikidata-ec2-"
  description = "SSH access to Wikidata processing instance"
  vpc_id      = data.aws_vpc.default.id

  ingress {
    description = "SSH from my laptop only"
    from_port   = 22
    to_port     = 22
    protocol    = "tcp"
    cidr_blocks = [var.ssh_allowed_cidr]
  }

  egress {
    description = "Outbound access"
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }
}

resource "aws_iam_role" "wikidata" {
  name = "wikidata-extraction-ec2-role"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect = "Allow"
      Principal = {
        Service = "ec2.amazonaws.com"
      }
      Action = "sts:AssumeRole"
    }]
  })
}

resource "aws_iam_role_policy" "s3_access" {
  name = "wikidata-s3-access"
  role = aws_iam_role.wikidata.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid      = "ListRequiredPrefixes"
        Effect   = "Allow"
        Action   = ["s3:ListBucket"]
        Resource = "arn:aws:s3:::${var.bucket_name}"
        Condition = {
          StringLike = {
            "s3:prefix" = [
              "${var.candidate_prefix}*",
              "${var.output_prefix}*"
            ]
          }
        }
      },
      {
        Sid    = "ReadRequiredObjects"
        Effect = "Allow"
        Action = ["s3:GetObject"]
        Resource = [
          "arn:aws:s3:::${var.bucket_name}/${var.wikidata_key}",
          "arn:aws:s3:::${var.bucket_name}/${var.candidate_prefix}*",
          "arn:aws:s3:::${var.bucket_name}/${var.output_prefix}*"
        ]
      },
      {
        Sid    = "WritePipelineOutputs"
        Effect = "Allow"
        Action = ["s3:PutObject"]
        Resource = [
          "arn:aws:s3:::${var.bucket_name}/${var.output_prefix}*"
        ]
      }
    ]
  })
}

resource "aws_iam_instance_profile" "wikidata" {
  name = "wikidata-extraction-instance-profile"
  role = aws_iam_role.wikidata.name
}

resource "aws_instance" "wikidata" {
  ami                         = data.aws_ami.ubuntu.id
  instance_type               = var.instance_type
  subnet_id                   = data.aws_subnet.selected.id
  vpc_security_group_ids      = [aws_security_group.wikidata.id]
  key_name                    = aws_key_pair.wikidata.key_name
  iam_instance_profile        = aws_iam_instance_profile.wikidata.name
  associate_public_ip_address = true

  metadata_options {
    http_endpoint               = "enabled"
    http_tokens                 = "required"
    http_put_response_hop_limit = 1
  }

  root_block_device {
    volume_size           = var.root_volume_size
    volume_type           = "gp3"
    encrypted             = true
    delete_on_termination = true
  }

  user_data = <<-USERDATA
    #!/bin/bash
    set -eux

    cat > /usr/local/sbin/mount-wikidata-data.sh <<'SCRIPT'
    #!/bin/bash
    set -euo pipefail

    for attempt in $(seq 1 120); do
      DEVICE=$(lsblk -b -dn -o NAME,SIZE,TYPE | \
        awk '$3 == "disk" && $2 > 250000000000 {print "/dev/" $1; exit}')

      if [ -n "$DEVICE" ] && [ -b "$DEVICE" ]; then
        break
      fi

      sleep 5
    done

    if [ -z "$DEVICE" ] || [ ! -b "$DEVICE" ]; then
      echo "Data EBS volume not found"
      exit 1
    fi

    if ! blkid "$DEVICE" >/dev/null 2>&1; then
      mkfs.ext4 -F "$DEVICE"
    fi

    UUID=$(blkid -s UUID -o value "$DEVICE")

    mkdir -p /data

    if ! grep -q "UUID=$UUID /data " /etc/fstab; then
      echo "UUID=$UUID /data ext4 defaults,nofail 0 2" >> /etc/fstab
    fi

    mount /data
    mkdir -p /data/wikidata_relationship_pipeline
    mkdir -p /data/tmp

    SCRIPT

    chmod +x /usr/local/sbin/mount-wikidata-data.sh

    cat > /etc/systemd/system/wikidata-data-mount.service <<'SERVICE'
    [Unit]
    Description=Mount persistent Wikidata EBS data volume
    After=local-fs.target
    Before=multi-user.target

    [Service]
    Type=oneshot
    ExecStart=/usr/local/sbin/mount-wikidata-data.sh
    RemainAfterExit=yes
    Restart=on-failure
    RestartSec=10

    [Install]
    WantedBy=multi-user.target
    SERVICE

    systemctl daemon-reload
    systemctl enable --now wikidata-data-mount.service
  USERDATA

  tags = {
    Name = "wikidata-extraction"
  }

  depends_on = [
    aws_iam_role_policy.s3_access
  ]
}

resource "aws_ebs_volume" "wikidata_data" {
  availability_zone = data.aws_subnet.selected.availability_zone
  size              = var.data_volume_size
  type              = "gp3"
  encrypted         = true

  lifecycle {
    prevent_destroy = true
  }

  tags = {
    Name = "wikidata-data-volume"
  }
}

resource "aws_volume_attachment" "wikidata_data" {
  device_name = "/dev/sdf"
  volume_id   = aws_ebs_volume.wikidata_data.id
  instance_id = aws_instance.wikidata.id
}