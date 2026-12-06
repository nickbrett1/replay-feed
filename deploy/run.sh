#!/usr/bin/env bash
# Run one probe configuration on ryzen.
#
#   deploy/run.sh <config-id> <image-tag> [--duration-s N]
#   deploy/run.sh cfg2 f1217e1d25655a39ac2ba94ed6386d992ec78068
#
# Why a script and not a `docker run` typed out each time: the spike's run
# matrix is only valid if each config's flag set is byte-identical across every
# repetition. A docker run composed fresh from a description can differ in one
# flag -- `--cpuset-cpus` vs `--cpuset`, a dropped `--ipc host`, an inherited
# `--ulimit` -- and the run still looks normal while measuring a different
# configuration. This file is the single definition, so the difference between
# cfg1 and cfg2 is exactly what the spike says it is.
#
# It is also what a later control plane shells out to, so nothing here is
# thrown away when the spike ends.
#
# CONFIG IDS (see the spike order §3 and §3.4)
#   cfg1  baseline container, default flags
#   cfg2  tuned container: ipc host, cpuset, rtprio, SYS_NICE
#   cfg3  bare host process -- NOT run by this script, see deploy/README.md
#   cfg2a cfg1 + cpuset only          (bisect, only if cfg2 ~= cfg3)
#   cfg2b cfg2a + ipc host            (bisect)
#   cfg3b cfg3 without RT scheduling  (bisect)
#
# Pinned tag only. Never `:latest`: this matrix exists to compare numbers, and
# a tag that moves underneath the comparison invalidates it. Watchtower is
# deliberately absent from every invocation below.

set -euo pipefail

IMAGE_REPO="${IMAGE_REPO:-ghcr.io/nickbrett1/replay-feed}"
RUNS_DIR="${RUNS_DIR:-/srv/appdata/replay-feed-spike/runs}"
RATE_HZ="${RATE_HZ:-1000}"
DURATION_S="${DURATION_S:-120}"
SPIN_US="${SPIN_US:-0}"
# Timer slack is per-thread and inherited from the kernel default (~50 us) by
# every configuration alike, so leaving it unset means every config is running
# against the same uncontrolled term. Pinning it is how the comparison opts out
# of that -- but ONLY when asked: an unset value must reach the probe as an
# absent flag, so the probe records the inherited default and calls no setter.
# That keeps a run from this script comparable to every run collected before
# the flag existed.
TIMER_SLACK_NS="${TIMER_SLACK_NS:-}"

die() { echo "run.sh: $*" >&2; exit 1; }

config="${1:-}"
tag="${2:-}"
[ -n "$config" ] || die "usage: run.sh <config-id> <image-tag> [--duration-s N]"
[ -n "$tag" ] || die "usage: run.sh <config-id> <image-tag> [--duration-s N]"

# Accept a trailing --duration-s for the 60s exploratory pass.
shift 2
while [ $# -gt 0 ]; do
  case "$1" in
    --duration-s) DURATION_S="${2:?--duration-s needs a value}"; shift 2 ;;
    --duration-s=*) DURATION_S="${1#*=}"; shift ;;
    --timer-slack-ns) TIMER_SLACK_NS="${2:?--timer-slack-ns needs a value}"; shift 2 ;;
    --timer-slack-ns=*) TIMER_SLACK_NS="${1#*=}"; shift ;;
    *) die "unknown argument $1" ;;
  esac
done

[ "$tag" != "latest" ] || die "refusing :latest -- pass a pinned commit tag or digest"

TS="$(date -u +%Y%m%dT%H%M%SZ)"
OUT_HOST="$RUNS_DIR/$config-$TS"
mkdir -p "$OUT_HOST"

# --- per-config flag sets ----------------------------------------------------
# Nothing outside this block may add a flag. If a config needs a new knob, it
# goes here, so the diff between two configs stays readable.
COMMON=(
  --rm
  --name "replay-feed-probe-$config-$TS"
  -v "$OUT_HOST:/runs"
  -e "IMAGE_DIGEST=$tag"
  --entrypoint /usr/local/bin/replay-feed
)

ARGS=(
  --rate-hz "$RATE_HZ"
  --duration-s "$DURATION_S"
  --spin-us "$SPIN_US"
  --config-id "$config"
  --out /runs
)

# Only appended when set, so the argv below is byte-identical to a pre-flag run
# when nobody asks for a slack pin.
if [ -n "$TIMER_SLACK_NS" ]; then
  ARGS+=(--timer-slack-ns "$TIMER_SLACK_NS")
fi

case "$config" in
  cfg1)
    EXTRA=()
    ;;
  cfg2a)
    EXTRA=(--cpuset-cpus "5,13")
    ;;
  cfg2b)
    EXTRA=(--cpuset-cpus "5,13" --ipc host)
    ;;
  cfg2)
    EXTRA=(
      --ipc host
      --cpuset-cpus "5,13"
      --shm-size 2g
      --cap-add SYS_NICE
      --ulimit rtprio=80
      --ulimit memlock=-1
    )
    ;;
  *)
    die "unknown config '$config' (cfg1 cfg2 cfg2a cfg2b)"
    ;;
esac

echo "config   $config"
echo "image    $IMAGE_REPO:$tag"
echo "out      $OUT_HOST"
echo "flags    ${EXTRA[*]:-<none>}"
echo "slack    ${TIMER_SLACK_NS:-unset (inherits kernel default)}"
echo

# Resolve the digest before running, from the local image if present, else from
# the registry. This is the attribution anchor: a run whose digest nobody
# recorded cannot be compared to anything later.
DIGEST="$(docker image inspect "$IMAGE_REPO:$tag" --format '{{index .RepoDigests 0}}' 2>/dev/null || true)"
echo "digest   ${DIGEST:-<not resolved>}"

docker run "${COMMON[@]}" "${EXTRA[@]}" "$IMAGE_REPO:$tag" "${ARGS[@]}"

echo
echo "wrote $OUT_HOST"
echo "  run.json      status, config, digest, host state, applied sched policy,"
echo "                timer slack (requested/inherited/effective)"
echo "  metrics.json  p50/p99/p999/max lag, drift, misses"
