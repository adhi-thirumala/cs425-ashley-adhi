#!/usr/bin/env bash

set -e

tmp_script=$(mktemp)

cat > "$tmp_script" <<'REMOTE'
set -e

# Create user if needed
if ! id cs425 &>/dev/null; then
    useradd -m -s /bin/bash cs425
fi

# Add to wheel
usermod -aG wheel cs425

# Set password
echo 'cs425:npre442' | chpasswd

# Copy SSH keys from adhit2
mkdir -p /home/cs425/.ssh
cp /home/adhit2/.ssh/authorized_keys /home/cs425/.ssh/authorized_keys

# Fix ownership and permissions
chown -R cs425:cs425 /home/cs425/.ssh
chmod 700 /home/cs425/.ssh
chmod 600 /home/cs425/.ssh/authorized_keys

echo "cs425 configured successfully on $(hostname)"
REMOTE

for i in {4..10}; do
    host="425-VM$i"

    echo "Configuring $host..."

    # Upload the script as your normal SSH user
    scp -q "$tmp_script" "$host:/tmp/setup_cs425.sh"

    # Allocate a TTY so sudo can ask for your password
    ssh -t "$host" \
        "sudo bash -c 'bash /tmp/setup_cs425.sh && rm -f /tmp/setup_cs425.sh'"
done

rm -f "$tmp_script"
