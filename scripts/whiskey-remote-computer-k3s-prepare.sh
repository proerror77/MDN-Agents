#!/usr/bin/env bash
set -euo pipefail

REMOTE_HOST="${WHISKEY_REMOTE_HOST:-wishky-2-1}"
OUTPUT_DIR="${WHISKEY_REMOTE_COMPUTER_PREFLIGHT_DIR:-.mdn-agents/remote-adoption/whiskey}"
MODE="dry_run"

while [[ $# -gt 0 ]]; do
  case "$1" in
    --apply)
      MODE="apply"
      shift
      ;;
    --host)
      REMOTE_HOST="${2:?--host requires a value}"
      shift 2
      ;;
    --output-dir)
      OUTPUT_DIR="${2:?--output-dir requires a value}"
      shift 2
      ;;
    *)
      echo "usage: scripts/whiskey-remote-computer-k3s-prepare.sh [--apply] [--host <ssh-host>] [--output-dir <dir>]" >&2
      exit 1
      ;;
  esac
done

require_cmd() {
  if ! command -v "$1" >/dev/null 2>&1; then
    echo "whiskey remote-computer k3s prepare requires $1" >&2
    exit 1
  fi
}

require_cmd ssh
require_cmd jq
mkdir -p "$OUTPUT_DIR"

stamp="$(date -u +%Y%m%dT%H%M%SZ)"
json_file="$OUTPUT_DIR/remote-computer-k3s-prepare-$stamp.json"
text_file="$OUTPUT_DIR/remote-computer-k3s-prepare-$stamp.txt"

remote_payload="$(ssh "$REMOTE_HOST" "MODE='$MODE' bash -s" <<'REMOTE'
set -euo pipefail

mode="${MODE:-dry_run}"
modules_file="/etc/modules-load.d/mdn-agents-remote-computer.conf"
sysctl_file="/etc/sysctl.d/99-mdn-agents-remote-computer.conf"
containerd_tmpl="/var/lib/rancher/k3s/agent/etc/containerd/config.toml.tmpl"
modules_line="br_netfilter"
sysctl_lines=$'net.bridge.bridge-nf-call-iptables = 1
net.ipv4.ip_forward = 1'
gvisor_stanza=$'[plugins."io.containerd.grpc.v1.cri".containerd.runtimes.runsc]
  runtime_type = "io.containerd.runsc.v1"'

current_bridge_value="missing"
if [[ -e /proc/sys/net/bridge/bridge-nf-call-iptables ]]; then
  current_bridge_value="$(cat /proc/sys/net/bridge/bridge-nf-call-iptables 2>/dev/null || printf 'unknown')"
fi
current_ip_forward="$(sysctl -n net.ipv4.ip_forward 2>/dev/null || printf 'unknown')"
module_loaded="false"
if lsmod 2>/dev/null | awk '{print $1}' | grep -qx br_netfilter; then
  module_loaded="true"
fi
modules_file_present="false"
if [[ -s "$modules_file" ]] && grep -qx "$modules_line" "$modules_file" 2>/dev/null; then
  modules_file_present="true"
fi
sysctl_file_present="false"
if [[ -s "$sysctl_file" ]] && grep -q '^net\.bridge\.bridge-nf-call-iptables = 1$' "$sysctl_file" 2>/dev/null; then
  sysctl_file_present="true"
fi
runsc_installed="false"
if command -v runsc >/dev/null 2>&1 && command -v containerd-shim-runsc-v1 >/dev/null 2>&1; then
  runsc_installed="true"
fi
k3s_containerd_gvisor_configured="false"
if [[ -s "$containerd_tmpl" ]] && grep -Fq 'io.containerd.runsc.v1' "$containerd_tmpl" 2>/dev/null; then
  k3s_containerd_gvisor_configured="true"
fi

actions_json='[]'
result_status="planned"
changed=false

if [[ "$mode" == "apply" ]]; then
  if [[ "$module_loaded" != "true" ]]; then
    modprobe br_netfilter
    changed=true
    module_loaded="true"
    actions_json="$(jq -nc --argjson prev "$actions_json" '$prev + ["modprobe br_netfilter"]')"
  fi
  if [[ "$modules_file_present" != "true" ]]; then
    printf '%s
' "$modules_line" >"$modules_file"
    changed=true
    modules_file_present="true"
    actions_json="$(jq -nc --argjson prev "$actions_json" --arg path "$modules_file" '$prev + ["write " + $path]')"
  fi
  desired_sysctl="$(printf '%s
' "$sysctl_lines")"
  current_sysctl_file="$(cat "$sysctl_file" 2>/dev/null || printf '')"
  if [[ "$current_sysctl_file" != "$desired_sysctl" ]]; then
    printf '%s
' "$desired_sysctl" >"$sysctl_file"
    changed=true
    sysctl_file_present="true"
    actions_json="$(jq -nc --argjson prev "$actions_json" --arg path "$sysctl_file" '$prev + ["write " + $path]')"
  fi
  sysctl --system >/dev/null
  current_bridge_value="$(sysctl -n net.bridge.bridge-nf-call-iptables 2>/dev/null || printf 'unknown')"
  current_ip_forward="$(sysctl -n net.ipv4.ip_forward 2>/dev/null || printf 'unknown')"
  actions_json="$(jq -nc --argjson prev "$actions_json" '$prev + ["sysctl --system"]')"

  if [[ "$runsc_installed" != "true" ]]; then
    arch="$(uname -m)"
    case "$arch" in
      x86_64|aarch64) ;;
      *) echo "unsupported architecture for gVisor runsc: $arch" >&2; exit 1 ;;
    esac
    gvisor_tmp="$(mktemp -d)"
    trap 'rm -rf "$gvisor_tmp"' EXIT
    base_url="https://storage.googleapis.com/gvisor/releases/release/latest/${arch}"
    for bin in runsc containerd-shim-runsc-v1; do
      curl -fsSL "${base_url}/${bin}" -o "${gvisor_tmp}/${bin}"
      curl -fsSL "${base_url}/${bin}.sha512" -o "${gvisor_tmp}/${bin}.sha512"
      (cd "$gvisor_tmp" && sha512sum -c "${bin}.sha512" >/dev/null)
      install -m 0755 "${gvisor_tmp}/${bin}" "/usr/local/bin/${bin}"
    done
    changed=true
    runsc_installed="true"
    actions_json="$(jq -nc --argjson prev "$actions_json" '$prev + ["install verified gVisor runsc + containerd-shim-runsc-v1"]')"
  fi

  if [[ "$k3s_containerd_gvisor_configured" != "true" ]]; then
    mkdir -p "$(dirname "$containerd_tmpl")"
    if [[ ! -s "$containerd_tmpl" ]]; then
      printf '{{ template "base" . }}

%s
' "$gvisor_stanza" >"$containerd_tmpl"
    else
      printf '
%s
' "$gvisor_stanza" >>"$containerd_tmpl"
    fi
    changed=true
    k3s_containerd_gvisor_configured="true"
    actions_json="$(jq -nc --argjson prev "$actions_json" --arg path "$containerd_tmpl" '$prev + ["configure runsc in " + $path]')"
    if command -v systemctl >/dev/null 2>&1 && systemctl is-active --quiet k3s 2>/dev/null; then
      systemctl restart k3s
      actions_json="$(jq -nc --argjson prev "$actions_json" '$prev + ["systemctl restart k3s"]')"
    fi
  fi
  result_status="applied"
else
  if [[ "$module_loaded" != "true" ]]; then
    actions_json="$(jq -nc --argjson prev "$actions_json" '$prev + ["would run modprobe br_netfilter"]')"
  fi
  if [[ "$modules_file_present" != "true" ]]; then
    actions_json="$(jq -nc --argjson prev "$actions_json" --arg path "$modules_file" '$prev + ["would write " + $path]')"
  fi
  if [[ "$sysctl_file_present" != "true" || "$current_bridge_value" != "1" || "$current_ip_forward" != "1" ]]; then
    actions_json="$(jq -nc --argjson prev "$actions_json" --arg path "$sysctl_file" '$prev + ["would write " + $path, "would run sysctl --system"]')"
  fi
  if [[ "$runsc_installed" != "true" ]]; then
    actions_json="$(jq -nc --argjson prev "$actions_json" '$prev + ["would install verified gVisor runsc + containerd-shim-runsc-v1"]')"
  fi
  if [[ "$k3s_containerd_gvisor_configured" != "true" ]]; then
    actions_json="$(jq -nc --argjson prev "$actions_json" --arg path "$containerd_tmpl" '$prev + ["would configure runsc handler in " + $path]')"
  fi
fi

jq -n \
  --arg generated_at "$(date -u +%Y-%m-%dT%H:%M:%SZ)" \
  --arg mode "$mode" \
  --arg status "$result_status" \
  --arg hostname "$(hostname)" \
  --arg modules_file "$modules_file" \
  --arg sysctl_file "$sysctl_file" \
  --arg containerd_tmpl "$containerd_tmpl" \
  --argjson module_loaded "$module_loaded" \
  --argjson modules_file_present "$modules_file_present" \
  --argjson sysctl_file_present "$sysctl_file_present" \
  --arg bridge_value "$current_bridge_value" \
  --arg ip_forward "$current_ip_forward" \
  --argjson runsc_installed "$runsc_installed" \
  --argjson k3s_containerd_gvisor_configured "$k3s_containerd_gvisor_configured" \
  --argjson changed "$changed" \
  --argjson actions "$actions_json" \
  '{
    generated_at: $generated_at,
    mode: $mode,
    status: $status,
    hostname: $hostname,
    module_loaded: $module_loaded,
    modules_file: $modules_file,
    modules_file_present: $modules_file_present,
    sysctl_file: $sysctl_file,
    sysctl_file_present: $sysctl_file_present,
    bridge_nf_call_iptables: $bridge_value,
    ip_forward: $ip_forward,
    runsc_installed: $runsc_installed,
    containerd_tmpl: $containerd_tmpl,
    k3s_containerd_gvisor_configured: $k3s_containerd_gvisor_configured,
    changed: $changed,
    actions: $actions
  }'
REMOTE
)"

printf '%s
' "$remote_payload" >"$json_file"

jq -r '
  [
    "Whiskey Remote Computer k3s Prepare",
    "generated_at=" + .generated_at,
    "hostname=" + .hostname,
    "mode=" + .mode,
    "status=" + .status,
    "module_loaded=" + (.module_loaded | tostring),
    "modules_file=" + .modules_file,
    "modules_file_present=" + (.modules_file_present | tostring),
    "sysctl_file=" + .sysctl_file,
    "sysctl_file_present=" + (.sysctl_file_present | tostring),
    "bridge_nf_call_iptables=" + .bridge_nf_call_iptables,
    "ip_forward=" + .ip_forward,
    "runsc_installed=" + (.runsc_installed | tostring),
    "k3s_containerd_gvisor_configured=" + (.k3s_containerd_gvisor_configured | tostring),
    "changed=" + (.changed | tostring),
    "",
    "actions:",
    (if (.actions | length) == 0 then "- none" else (.actions[] | "- " + .) end)
  ] | flatten | .[]
' "$json_file" >"$text_file"

cat "$text_file"
printf '
json=%s
text=%s
' "$json_file" "$text_file"
