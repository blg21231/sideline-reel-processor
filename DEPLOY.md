# SidelineReel Processor Service — Deploy Runbook (Google Cloud Run Jobs)

The processor is a **batch job**, not a server: each execution scans
`sideline.jobs` for claimable work, processes every job end to end
(splice → triage → double-verified judging → finalize → render), and
exits. **Primary trigger is event-driven** (since Dec 7, 2026): a
Supabase trigger on `sideline.jobs` INSERT calls the
`processor-trigger` Cloud Run service, which starts an execution
within ~2 seconds of a job being created. Cloud Scheduler is only a
15-minute safety sweep for stranded/rotated-out work. The pipeline's
claim fence makes overlapping executions safe (a run that finds a
live claim stands down — see "Overlap & safety" below).

Everything below is placeholders — fill in your own project/region.
Nothing here prints or invents a secret: the three required values
already exist in the backend's environment and move to Secret
Manager by hand.

## 0. Variables

```bash
PROJECT_ID=<your-gcp-project-id>        # a project with billing enabled
REGION=us-central1
REPO=sideline                            # Artifact Registry repository name
IMAGE=$REGION-docker.pkg.dev/$PROJECT_ID/$REPO/processor:latest
JOB=sideline-processor
```

Prerequisites: `gcloud` authenticated against the project
(`gcloud auth login` + `gcloud config set project $PROJECT_ID`), and
the Cloud Run, Cloud Build, Artifact Registry, Cloud Scheduler, and
Secret Manager APIs enabled:

```bash
gcloud services enable run.googleapis.com cloudbuild.googleapis.com \
  artifactregistry.googleapis.com cloudscheduler.googleapis.com \
  secretmanager.googleapis.com
```

## 1. Secrets (values come from the existing backend env)

The worker needs exactly the backend's three values — copy them from
the Vercel project **sideline-reel-backend** (Settings → Environment
Variables) or wherever the backend's env is managed. Enter each value
interactively; do not put secrets in shell history or in this repo.

```bash
# run once per secret; paste the value at the prompt
printf %s "SUPABASE_URL SUPABASE_SERVICE_ROLE_KEY OPENROUTER_API_KEY" | \
  tr ' ' '\n' | while read -r name; do
    gcloud secrets create "$name" --replication-policy=automatic 2>/dev/null || true
    echo "Paste the value for $name, then Ctrl-D:"
    gcloud secrets versions add "$name"
  done

# let Cloud Run read them (use the project's default compute SA or a
# dedicated one; grant each secret individually in production)
PROJECT_NUMBER=$(gcloud projects describe $PROJECT_ID --format='value(projectNumber)')
for name in SUPABASE_URL SUPABASE_SERVICE_ROLE_KEY OPENROUTER_API_KEY; do
  gcloud secrets add-iam-policy-binding "$name" \
    --member="serviceAccount:$PROJECT_NUMBER-compute@developer.gserviceaccount.com" \
    --role="roles/secretmanager.secretAccessor"
done
```

## 2. Build & push the image

Artifact Registry repo (once):

```bash
gcloud artifacts repositories create $REPO \
  --repository-format=docker --location=$REGION \
  --description="SidelineReel images"
```

Build with Cloud Build (no local Docker needed) from this directory:

```bash
gcloud builds submit --tag $IMAGE .
```

(or, with a local Docker: `docker build -t $IMAGE . && docker push $IMAGE`
after `gcloud auth configure-docker $REGION-docker.pkg.dev`.)

## 3. Create the Cloud Run Job

```bash
gcloud run jobs create $JOB \
  --image $IMAGE \
  --region $REGION \
  --task-timeout 3600s \
  --max-retries 1 \
  --cpu 4 \
  --memory 8Gi \
  --set-secrets SUPABASE_URL=SUPABASE_URL:latest,SUPABASE_SERVICE_ROLE_KEY=SUPABASE_SERVICE_ROLE_KEY:latest,OPENROUTER_API_KEY=OPENROUTER_API_KEY:latest \
  --set-env-vars WORKER_CONCURRENCY=16,DOUBLE_VERIFY=on,WORKER_JOB_MAX_MS=3000000,WORKER_MAX_JOBS=10,WORKER_SLICE_MS=120000,WORKER_RUN_MAX_MS=2700000
```

Notes:

- `--task-timeout 3600s` is the hard ceiling (and the Cloud Run
  Jobs maximum — it cannot be raised). The runner is built to never
  reach it: `WORKER_SLICE_MS` (2 min) bounds each advance call,
  `WORKER_JOB_MAX_MS` (50 min of active time) rotates a single job
  out, and `WORKER_RUN_MAX_MS` (45 min) ends the whole run with a
  clean exit. A job that hits a budget is left `processing` with all
  per-unit progress saved and its claim already released — the next
  execution (≤1 min away) resumes it immediately.
- `taskCount` stays 1: the runner is unsharded (every task would
  run the same scan), and cross-game concurrency comes from
  overlapping executions plus the in-call fan-out
  (`WORKER_CONCURRENCY`), not from parallel tasks. Raising
  `--tasks`/`--parallelism` would only multiply stand-down scans.
- CPU/memory are sized for `ZOOM_PARALLEL` ffmpeg encodes alongside
  the model-call fan-out. If zoom renders time out in the logs, raise
  CPU before touching concurrency.
- To update after a code change: rebuild/push the image, then
  `gcloud run jobs update $JOB --image $IMAGE --region $REGION`.

## 4. Triggers: event-driven primary + 15-minute safety tick

**Primary (event-driven, Dec 7, 2026).** A Postgres trigger
`jobs_processor_trigger` on `sideline.jobs` (AFTER INSERT, WHEN
status='queued') runs `sideline.notify_processor_trigger()`, which
reads the shared token from Supabase Vault (`processor_trigger_token`)
and POSTs via pg_net to the `processor-trigger` Cloud Run service
(`POST /trigger`, header `x-trigger-token`). That service — running
as `app-processor-trigger@` with job-scoped `roles/run.developer` on
this job only — calls the Run API `:run` and returns the execution
operation name. End-to-end INSERT → execution created: ~2s
(verified Dec 7, 2026). All of it is Terraform-managed
(`~/workspace/gcp-migration/terraform/event-trigger.tf`); the
trigger service code is `~/workspace/gcp-migration/trigger-service/`.

**Safety sweep (Cloud Scheduler).** Scheduler still invokes the Run
Admin API to start an execution, but only every 15 minutes
(`*/15 * * * *`, Etc/UTC, OAuth as the default compute SA — the SA
needs `roles/run.developer`). It exists to resume jobs the event
trigger can't see: a worker that died mid-claim, or a run that
rotated out at its budget. The scheduler job is Terraform-managed
(`google_cloud_scheduler_job.sideline_processor_tick`, imported
Dec 7, 2026); do NOT recreate it imperatively with the old
`gcloud scheduler jobs create ... --schedule "*/1 * * * *"` command —
the 1-minute tick (1,440 fires/day) was retired on purpose.

Manual run / smoke of a deployed job:

```bash
gcloud run jobs execute $JOB --region $REGION --wait
gcloud run jobs executions list --job $JOB --region $REGION
```

## 5. Overlap & safety

- **Overlap is expected and safe.** A 10-minute game can
  take longer than the 15-minute safety tick, and an event-triggered
  execution can land while a sweep execution is running. The worker's scan only picks
  jobs with no live claim (`claim_expires_at` null or expired), and
  every pipeline persist is fenced on the claim value: a runner that
  loses a claim stands down without writing. The worst case of an
  overlap is a second execution that scans, finds nothing claimable,
  and exits.
- **Claims are released per call; only a hard kill strands one.**
  `advanceJob` releases its claim (fenced) when it returns, so a
  runner that exits on its budgets leaves every job instantly
  resumable. The one stranding path is an execution killed
  mid-call — which is why the run budget exists: the previous
  runner shape (50-min budget checked between 30-min calls) was
  hard-killed by the 3600s timeout in both long executions of the
  Dec 7, 2026 three-game test, and each kill cost ~12–13 min of
  claim-lapse dead time. Within a run, jobs are served round-robin
  (one bounded advance call each per round), so concurrent games
  progress together instead of queueing behind one game's budget.
- **The Vercel app can stay live.** Its advance endpoints honor the
  same claim fence, so the app and the worker cannot corrupt each
  other. In practice the worker will win most claims (it holds them
  continuously); the app's polling becomes a no-op for jobs the
  worker owns. No app change is required to deploy this service.
- **Cost shape:** scale-to-zero. You pay only for execution minutes
  (4 CPU / 8 GiB while a game processes) plus OpenRouter calls. Idle
  minutes cost nothing but the scheduler's existence.
- **DOUBLE_VERIFY=on doubles strict-judge calls per candidate.**
  That is the accuracy lever (a make needs both calls to agree);
  turn it off only by setting `DOUBLE_VERIFY=off` on the job env.

## 6. Rollback

Stop the scheduler (`gcloud scheduler jobs pause $JOB-tick
--location $REGION`) and the app reverts to its built-in slice
processing exactly as before — the service writes only through the
pipeline's own job-row contract, so nothing it did needs unwinding.
