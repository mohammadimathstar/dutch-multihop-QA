output "instance_id" {
  description = "EC2 instance ID"
  value       = aws_instance.wikidata.id
}

output "public_ip" {
  description = "EC2 public IPv4 address"
  value       = aws_instance.wikidata.public_ip
}

output "availability_zone" {
  description = "EC2 availability zone"
  value       = aws_instance.wikidata.availability_zone
}

output "data_volume_id" {
  description = "Persistent EBS data volume ID"
  value       = aws_ebs_volume.wikidata_data.id
}

output "ssh_command" {
  description = "SSH command for connecting to EC2"
  value       = "ssh -i ~/.ssh/wikidata-ec2 ubuntu@${aws_instance.wikidata.public_ip}"
}
