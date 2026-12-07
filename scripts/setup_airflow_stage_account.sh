#!/usr/bin/env bash
# Create the restricted SSH service account used by the load_kahi_delivery_dev DAG.
#
# The key can only run rsync confined to one directory (rrsync -no-del), from one source
# IP: no shell, no other commands, no forwarding, and nothing can be deleted there. Run it
# as root on the stage host (colav.co):
#
#   setup_airflow_stage_account.sh "<pubkey>" <Airflow public IP> /home/fvergara/stages fvergara
#
# The account gets traverse-only access to the parents of the stage directory and
# read/write access inside it; the owner keeps full access to every file it creates.
# Revoke access by deleting ~airflow-stage/.ssh/authorized_keys (or the account).
set -euo pipefail

if [[ $# -lt 4 ]]; then
    sed -n '2,13p' "$0"
    exit 2
fi
pubkey=$1
source_ip=$2
stage_dir=$3
owner=$4
account=${5:-airflow-stage}

[[ $EUID -eq 0 ]] || { echo "Run as root (sudo)." >&2; exit 1; }
[[ $pubkey == "ssh-ed25519 "* ]] || { echo "Expected an ssh-ed25519 public key." >&2; exit 1; }
[[ $source_ip =~ ^[0-9.]+$ ]] || { echo "Bad source IP '$source_ip'." >&2; exit 1; }
[[ $stage_dir == /* && -d $stage_dir ]] || { echo "Stage dir '$stage_dir' must exist." >&2; exit 1; }
id "$owner" >/dev/null 2>&1 || { echo "Unknown owner '$owner'." >&2; exit 1; }
rrsync=$(command -v rrsync) || { echo "rrsync not found (rsync >= 3.2.4 ships it)." >&2; exit 1; }
command -v setfacl >/dev/null || { echo "setfacl not found (package acl)." >&2; exit 1; }

nologin=$(command -v nologin || echo /usr/sbin/nologin)
if ! id "$account" >/dev/null 2>&1; then
    # No password is set, so the account can only log in with the key below.
    useradd --system --create-home --shell "$nologin" "$account"
fi
home=$(getent passwd "$account" | cut -d: -f6)
install -d -m 700 -o "$account" -g "$account" "$home/.ssh"
options="restrict,from=\"$source_ip\",command=\"$rrsync -no-del $stage_dir\""
printf '%s %s\n' "$options" "$pubkey" > "$home/.ssh/authorized_keys"
chown "$account:$account" "$home/.ssh/authorized_keys"
chmod 600 "$home/.ssh/authorized_keys"

# Traverse-only access (x, no listing) to every parent the account cannot cross yet.
parent=$(dirname "$stage_dir")
while [[ $parent != / ]]; do
    if ! runuser -u "$account" -- test -x "$parent"; then
        setfacl -m "u:$account:x" "$parent"
        echo "traverse ACL on $parent"
    fi
    parent=$(dirname "$parent")
done
# Read/write inside the stage dir; defaults so new files stay manageable by both users.
setfacl -R -m "u:$account:rwX,u:$owner:rwX" "$stage_dir"
setfacl -R -d -m "u:$account:rwX,u:$owner:rwX" "$stage_dir"
echo "$account ready on $(hostname): rsync only inside $stage_dir, only from $source_ip."

# sshd settings that can block the account.
settings=$(sshd -T 2>/dev/null | grep -Ei '^(allowusers|allowgroups|denyusers|denygroups) ' || true)
if grep -qi '^allowusers ' <<<"$settings" && ! grep -qiw "$account" <<<"$settings"; then
    echo "WARNING: AllowUsers is set and does not include $account; add it and reload sshd." >&2
fi
