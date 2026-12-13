# TokenGate on EC2 across availability zones (#44): 7 hosts in the default VPC. See README.md.
#
#   infra   AZ a  Redis, Toxiproxy, Prometheus
#   client  AZ a  HAProxy, loadgen, experiments/aws/run.sh
#   gw-1..5 AZs a b c a b, one gateway and one mock worker each
#
# Every host powers off (and so terminates) ttl_minutes after each boot: a forgotten cluster
# removes itself. Run deploy/aws/up.sh, not terraform directly; it fills in ssh_cidr.

terraform {
  required_version = ">= 1.5"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.0"
    }
  }
}

provider "aws" {
  region = var.region
  default_tags {
    tags = { Project = "tokengate-p44" }
  }
}

variable "region" {
  type    = string
  default = "us-west-2"
}

variable "azs" {
  description = "Three AZs: hosts use azs[0], azs[1] and azs[2]"
  type        = list(string)
  default     = ["us-west-2a", "us-west-2b", "us-west-2c"]
}

variable "instance_type" {
  description = "Graviton (…g.…) by default: the same arm64 images as an Apple-silicon laptop"
  type        = string
  default     = "c7g.large"
}

variable "ssh_cidr" {
  description = "The only address allowed to SSH in, a.b.c.d/32 (up.sh sets it to yours)"
  type        = string
}

variable "public_key_path" {
  type    = string
  default = "~/.ssh/tokengate-p44.pub"
}

variable "ttl_minutes" {
  description = "Each host powers off this long after every boot (a Learner Lab session is 240 min)"
  type        = number
  default     = 230
}

locals {
  # role -> AZ (index into var.azs) and host number in its default subnet (the private IP's offset)
  hosts = {
    infra  = { az = 0, num = 10 }
    client = { az = 0, num = 11 }
    gw-1   = { az = 0, num = 21 }
    gw-2   = { az = 1, num = 22 }
    gw-3   = { az = 2, num = 23 }
    gw-4   = { az = 0, num = 24 }
    gw-5   = { az = 1, num = 25 }
  }
  arch = can(regex("^[a-z]+[0-9]+g[a-z]*\\.", var.instance_type)) ? "arm64" : "x86_64"
}

data "aws_vpc" "default" {
  default = true
}

data "aws_subnet" "az" {
  for_each          = toset(var.azs)
  vpc_id            = data.aws_vpc.default.id
  availability_zone = each.value
  default_for_az    = true
}

data "aws_ssm_parameter" "ami" {
  name = "/aws/service/ami-amazon-linux-latest/al2023-ami-kernel-default-${local.arch}"
}

resource "aws_key_pair" "operator" {
  key_name_prefix = "tokengate-p44-"
  public_key      = file(pathexpand(var.public_key_path))
}

resource "aws_security_group" "cluster" {
  name_prefix = "tokengate-p44-"
  description = "TokenGate #44: SSH from the operator, anything between cluster hosts"
  vpc_id      = data.aws_vpc.default.id

  ingress {
    description = "SSH from the operator"
    from_port   = 22
    to_port     = 22
    protocol    = "tcp"
    cidr_blocks = [var.ssh_cidr]
  }

  ingress {
    description = "Everything between cluster hosts"
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    self        = true
  }

  egress {
    description = "Image pulls and package installs"
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }
}

resource "aws_instance" "host" {
  for_each = local.hosts

  ami                                  = data.aws_ssm_parameter.ami.insecure_value
  instance_type                        = var.instance_type
  subnet_id                            = data.aws_subnet.az[var.azs[each.value.az]].id
  private_ip                           = cidrhost(data.aws_subnet.az[var.azs[each.value.az]].cidr_block, each.value.num)
  vpc_security_group_ids               = [aws_security_group.cluster.id]
  key_name                             = aws_key_pair.operator.key_name
  associate_public_ip_address          = true
  instance_initiated_shutdown_behavior = "terminate"
  user_data = templatefile("${path.module}/user-data.sh", {
    role        = each.key
    ttl_minutes = var.ttl_minutes
  })

  root_block_device {
    volume_type           = "gp3"
    volume_size           = 12
    delete_on_termination = true
  }

  metadata_options {
    http_tokens = "required"
  }

  tags        = { Name = "tokengate-${each.key}", Role = each.key }
  volume_tags = { Project = "tokengate-p44", Name = "tokengate-${each.key}" }

  lifecycle {
    # A new AMI release or user-data edit must not replace hosts in the middle of a session.
    ignore_changes = [ami, user_data]
  }
}

output "hosts" {
  value = {
    for k, h in aws_instance.host : k => {
      public_ip  = h.public_ip
      private_ip = h.private_ip
      az         = h.availability_zone
    }
  }
}

output "instance_type" {
  value = var.instance_type
}

output "arch" {
  value = local.arch
}

output "region" {
  value = var.region
}
