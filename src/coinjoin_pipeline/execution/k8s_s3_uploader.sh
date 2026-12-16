mkdir -p "/artifacts/$RUN_ID/.k8s"
write_s3_credentials
# emulation_logs.zip is a byte-for-byte copy of coinjoin_emulator_data, which is uploaded anyway,
# and nothing reads it from S3. s5cmd 2.3.0 does not match --exclude relative to the source
# directory, so the pattern starts with a wildcard.
sync_run() {
  s5 sync --exclude '*/coinjoin_emulator_data/emulation_logs.zip' "/artifacts/$RUN_ID/" "$ARTIFACT_URI/$RUN_ID/"
}
# Read the shared volume frequently. The API is only a fallback for a controller
# that never starts or dies without publishing a result.
deadline=$(($(date +%s) + EMULATION_TIMEOUT_SECONDS))
next_probe=0
while [ ! -f /artifacts/.controller.done ] && [ ! -f /artifacts/.controller.failed ]; do
  now=$(date +%s)
  if [ "$now" -ge "$deadline" ]; then
    printf 'controller exceeded emulation timeout (%ss)\n' "$EMULATION_TIMEOUT_SECONDS" >&2
    break
  fi
  if [ "$now" -ge "$next_probe" ]; then
    timeout=$((deadline - now))
    if [ "$timeout" -gt 10 ]; then timeout=10; fi
    # Terminated and waiting are mutually exclusive. Exit code 0 also requires a marker.
    state="$(kubectl --namespace "$NAMESPACE" get pod "$POD_NAME" --request-timeout="${timeout}s" \
      -o 'jsonpath={range .status.containerStatuses[?(@.name=="controller")]}{.state.terminated.exitCode}{.state.waiting.reason}{end}' \
      2>/dev/null)" || state=
    # A marker published during the request takes precedence over the observed pod state.
    if [ -f /artifacts/.controller.done ] || [ -f /artifacts/.controller.failed ]; then
      break
    fi
    case "$state" in
      [0-9]*)
        printf 'controller terminated without completion marker (exit %s)\n' "$state" >&2
        break ;;
      ErrImagePull|ImagePullBackOff|InvalidImageName|CreateContainerConfigError)
        printf 'controller failed to start: %s\n' "$state" >&2
        break ;;
    esac
    now=$(date +%s)
    next_probe=$((now + 300))
  fi
  if [ "$now" -lt "$deadline" ]; then
    if [ $((deadline - now)) -lt 2 ]; then sleep 1; else sleep 2; fi
  fi
done
if [ ! -f /artifacts/.controller.done ] || [ -f /artifacts/.controller.failed ]; then
  # A gated startup refused by ResourceQuota never ran the simulation.
  # Preserve its unique receipt. Publish it last so the next admission cannot
  # race an earlier uploader writing into the same attempt prefix.
  if [ -f /artifacts/.controller.failed ] && grep -Eq '^startup-quota-v1:[0-9a-f]{32}$' /artifacts/.controller.failed; then
    sync_run
    s5 cp /artifacts/.controller.failed "$ARTIFACT_URI/$RUN_ID/.k8s/upload.failed"
    exit 1
  fi
  printf 'failed\n' > "/artifacts/$RUN_ID/.k8s/upload.failed"
  s5 cp "/artifacts/$RUN_ID/.k8s/upload.failed" "$ARTIFACT_URI/$RUN_ID/.k8s/upload.failed" || true
  sync_run || true
  exit 1
fi
sync_run
printf 'done\n' > "/artifacts/$RUN_ID/.k8s/upload.done"
s5 cp "/artifacts/$RUN_ID/.k8s/upload.done" "$ARTIFACT_URI/$RUN_ID/.k8s/upload.done"
