#!/usr/bin/env bash
# Create the restricted SSH service account used by the load_oxomoc_colombia_production DAG.
#
# The key can only open one port forward, from one source IP: no shell, no commands, no
# agent or X11 forwarding. Run it as root on each host of the tunnel:
#
#   jump host (colav.co):         setup_airflow_sync_account.sh "<pubkey>" master.colav.co:22 <Airflow public IP>
#   production (master.colav.co): setup_airflow_sync_account.sh "<pubkey>" 127.0.0.1:27017 <jump host IP>
#
# Revoke access by deleting ~airflow-sync/.ssh/authorized_keys (or the account).
set -euo pipefail

if [[ $# -lt 3 ]]; then
    sed -n '2,10p' "$0"
    exit 2
fi
pubkey=$1
permitopen=$2
source_ip=$3
account=${4:-airflow-sync}

[[ $EUID -eq 0 ]] || { echo "Run as root (sudo)." >&2; exit 1; }
[[ $pubkey == "ssh-ed25519 "* ]] || { echo "Expected an ssh-ed25519 public key." >&2; exit 1; }
[[ $permitopen =~ ^[A-Za-z0-9.-]+:[0-9]+$ ]] || { echo "Bad host:port '$permitopen'." >&2; exit 1; }
[[ $source_ip =~ ^[0-9.]+$ ]] || { echo "Bad source IP '$source_ip'." >&2; exit 1; }

nologin=$(command -v nologin || echo /usr/sbin/nologin)
if ! id "$account" >/dev/null 2>&1; then
    # No password is set, so the account can only log in with the key below.
    useradd --system --create-home --shell "$nologin" "$account"
fi
home=$(getent passwd "$account" | cut -d: -f6)
install -d -m 700 -o "$account" -g "$account" "$home/.ssh"
options="restrict,port-forwarding,permitopen=\"$permitopen\",from=\"$source_ip\",command=\"/bin/false\""
printf '%s %s\n' "$options" "$pubkey" > "$home/.ssh/authorized_keys"
chown "$account:$account" "$home/.ssh/authorized_keys"
chmod 600 "$home/.ssh/authorized_keys"
echo "$account ready on $(hostname): forward only to $permitopen, only from $source_ip."

# sshd settings that can block the account or the forward.
settings=$(sshd -T 2>/dev/null | grep -Ei '^(allowtcpforwarding|disableforwarding|permitopen|allowusers|allowgroups|denyusers|denygroups) ' || true)
echo "${settings:-sshd -T unavailable; check AllowUsers/AllowTcpForwarding by hand.}"
if grep -qi '^allowusers ' <<<"$settings" && ! grep -qiw "$account" <<<"$settings"; then
    echo "WARNING: AllowUsers is set and does not include $account; add it and reload sshd." >&2
fi
