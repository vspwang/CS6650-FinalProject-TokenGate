#!/bin/bash
# cloud-init for every TokenGate host (#44), rendered by Terraform (main.tf).
# Role: ${role}. Powers off ${ttl_minutes} min after every boot; Terraform sets shutdown to terminate.
set -euxo pipefail

hostnamectl set-hostname "tokengate-${role}"

# Cost guard: runs on every boot, so a host the lab stops and restarts gets a fresh timer.
# Cancel with `sudo shutdown -c`; deploy/aws/ttl.sh pushes it back on every host.
cat >/etc/systemd/system/tokengate-ttl.service <<'EOF'
[Unit]
Description=TokenGate #44 cost guard: power off (terminate) ${ttl_minutes} min after boot
After=multi-user.target

[Service]
Type=oneshot
ExecStart=/usr/sbin/shutdown -h +${ttl_minutes} "TokenGate TTL: this host terminates"

[Install]
WantedBy=multi-user.target
EOF
systemctl daemon-reload
systemctl enable --now tokengate-ttl.service

dnf install -y docker tmux rsync
systemctl enable --now docker
usermod -aG docker ec2-user

install -d -o ec2-user -g ec2-user /home/ec2-user/tokengate /home/ec2-user/tokengate/logs
touch /var/lib/tokengate-ready
