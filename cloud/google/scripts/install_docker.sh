curl -fsSL https://download.docker.com/linux/ubuntu/gpg | apt-key add -
apt-key fingerprint 0EBFCD88
add-apt-repository "deb [arch=amd64] https://download.docker.com/linux/ubuntu $(lsb_release -cs) stable"
apt-get update -y
apt-get install docker-ce -y
usermod -aG docker ubuntu
mkdir -p /etc/docker
cat << EOF > /etc/docker/daemon.json
{
    "mtu": 8896,
    "registry-mirrors": ["https://mirror.gcr.io"],
    "default-ulimits": {
        "nofile": {
            "Name": "nofile",
            "Soft": 65536,
            "Hard": 65536
        }
    }
}
EOF
systemctl restart docker
gcloud auth --quiet configure-docker
