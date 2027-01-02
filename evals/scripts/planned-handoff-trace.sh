#!/usr/bin/env bash
# Run a planned handoff script with a passive capture of the service ports.
# Arguments: CPU burners, the script and its arguments. Both servers run
# unchanged. The report goes to $RUNNER_TEMP/trace, also after a failure.
set -euo pipefail
[[ ${GITHUB_ACTIONS:-} == true ]]
burners="$1" script="$2"
shift 2
out="$RUNNER_TEMP/trace"
mkdir -p "$out"
command -v tcpdump >/dev/null || sudo apt-get install -y -q tcpdump
ports='tcp and (port 7233 or port 7234 or port 7235 or port 9233)'
sudo tcpdump -i lo -n -B 131072 -Z root -w "$out/capture.pcap" "$ports" 2>"$out/tcpdump.txt" & capture=$!
pids=()
stop() { if (( ${#pids[@]} )); then kill "${pids[@]}" 2>/dev/null || true; fi; pids=(); }
trap stop EXIT
until grep -q 'listening on lo' "$out/tcpdump.txt"; do sleep 0.2; kill -0 "$capture"; done
for _ in $(seq "$burners"); do
  (while :; do :; done) & pids+=($!)
done
echo "Handoff load burners=$burners cpus=$(nproc)"
status=0
bash "$script" "$@" || status=$?
echo "Handoff load average $(cat /proc/loadavg)"
stop
sudo pkill -INT -x tcpdump
wait "$capture" || true
cat "$out/tcpdump.txt"
sudo chmod a+r "$out/capture.pcap"
grep -q '^0 packets dropped by kernel' "$out/tcpdump.txt" || { echo 'the capture lost packets' >&2; [[ $status != 0 ]] || status=1; }
../bin/handoff-trace "$out/capture.pcap" "$RUNNER_TEMP/planned-handoff-offline.log" | tee "$out/report.txt" || { [[ $status != 0 ]] || status=1; }
cp "$RUNNER_TEMP/planned-handoff-offline.log" "$out/eval.log"
exit "$status"
