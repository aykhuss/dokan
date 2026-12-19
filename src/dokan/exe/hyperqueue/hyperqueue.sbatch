#!/bin/bash
#SBATCH --job-name=dokan
#SBATCH --partition=normal
#SBATCH --nodes=1
#SBATCH --time=24:00:00
#SBATCH --output=hyperqueue-%j.log
#SBATCH --account=uzh10
#SBATCH --uenv=prgenv-gnu/26.9:v3
#SBATCH --view=default

############
# dokan with HyperQueue (hq) in a Slurm job
#  - an hq server and an hq worker run on this node; dokan sends its runs to hq
#  - while runs for at least half a node are waiting, hq adds up to MAX_NODES-1
#    1-node jobs (same partition and account); an extra node only gets runs that
#    keep at least half of it busy, and leaves after 5 min without work
#  - STOP_MARGIN before the time limit, dokan and hq stop; a follow-up job,
#    queued at the start, resumes the run and is cancelled once dokan finishes
#  - the whole job runs inside the uenv of the --uenv/--view lines (remove them if
#    not needed); Slurm passes it on to the follow-up job and the extra nodes
# Submit from the run folder, outside a uenv:  sbatch hyperqueue.sbatch
############

MAX_NODES=1               # nodes in total: this node plus extra nodes while runs wait
DOKAN_CPUS=8              # hardware threads of this node kept free for dokan (merges)
STOP_MARGIN=600           # seconds before the time limit at which dokan and hq stop
# > dokan command (`nnlojet-run config` fills in its full path)
NNLOJET_RUN=nnlojet-run

set -u
RUN=$SLURM_SUBMIT_DIR
cd "$RUN" || exit 1
{ [ -f config.json ] && [ -f hyperqueue.sbatch ]; } || { echo "submit from the run folder"; exit 1; }
command -v hq >/dev/null || { echo "hq not found in PATH"; exit 1; }
command -v uenv >/dev/null && uenv status

# > seconds dokan may run in this job
END=$(date -d "$(squeue --noheader --jobs="$SLURM_JOB_ID" --format=%e)" +%s)
LEFT=$((END - $(date +%s) - STOP_MARGIN))
[ "$LEFT" -gt 600 ] || { echo "time limit too short"; exit 1; }

# > follow-up job: resumes the run if this job stops at the time limit
NEXT=$(sbatch --parsable --dependency=afterany:"$SLURM_JOB_ID" hyperqueue.sbatch)
NEXT=${NEXT%%;*}
[ -n "$NEXT" ] || { echo "could not submit the follow-up job"; exit 1; }
echo "follow-up job $NEXT; to stop the run: scancel $SLURM_JOB_ID $NEXT"

fail() {
  echo "$1"
  scancel "$NEXT"
  hq server stop
  exit 1
}

# > hq server; its journal keeps hq's jobs for the follow-up job
export HQ_SERVER_DIR=$RUN/hq
mkdir -p "$HQ_SERVER_DIR"
hq server start --journal="$HQ_SERVER_DIR/journal" &
hq server wait --timeout=120 || fail "hq server did not start"

# > worker on this node: stops when dokan stops, so it only starts runs that end before
hq worker start --cpus=$(($(nproc) - DOKAN_CPUS)) --time-limit="${LEFT}s" &

# > extra 1-node jobs, at most as long as this job; a queue restored from the journal is kept
EXTRA_NODES=$((MAX_NODES - 1))
if [ "$EXTRA_NODES" -gt 0 ] && ! hq alloc list | grep -q SLURM; then
  SBATCH_ARGS=("--partition=$SLURM_JOB_PARTITION")
  [ -n "${SLURM_JOB_ACCOUNT:-}" ] && SBATCH_ARGS+=("--account=$SLURM_JOB_ACCOUNT")
  hq alloc add slurm --name=dokan-hq --time-limit="${LEFT}s" --max-worker-count="$EXTRA_NODES" \
    --backlog="$EXTRA_NODES" --min-utilization=0.5 --on-server-lost=stop -- "${SBATCH_ARGS[@]}" ||
    fail "hq alloc add failed"
fi

# > runs in flight: enough to fill all nodes plus 25 % waiting in hq
JOBS=$((MAX_NODES * $(nproc) * 5 / 4))

# > `yes ''` answers dokan's restart questions with their defaults
yes '' | timeout --kill-after=120 "$LEFT" "$NNLOJET_RUN" submit "$RUN" --policy hyperqueue \
  --jobs-max-concurrent "$JOBS" --local-cores "$DOKAN_CPUS" --no-live-monitor
rc=$?

case $rc in
  124 | 137) echo "dokan stopped at the time limit; follow-up job $NEXT resumes the run" ;;
  0)
    echo "dokan finished"
    scancel "$NEXT"
    ;;
  *)
    echo "dokan failed (exit code $rc)"
    scancel "$NEXT"
    ;;
esac

# > stops the workers and cancels the extra jobs; waiting runs stay in the journal
hq server stop
wait
