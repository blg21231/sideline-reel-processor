# SidelineReel — Processing Worker

The background worker for **SidelineReel**, the app that turns one full
youth-sports game video into highlight reels automatically. This
repository is the **canonical source** of the worker. (A snapshot of it
is also included in the `sideline-reel-backend` repository for
completeness; edit and deploy from here.)

The worker is a batch job, not a server. Each execution scans
`sideline.jobs` for claimable work and processes every job end to end:

1. **Splice** the game into 10-second windows (with a re-encode fallback
   for windows the fast cut cannot handle).
2. **Triage** each window with a recall-first video model
   (Gemini 3.1 Flash Lite via OpenRouter).
3. **Judge** each candidate twice with two independent strict-judge
   calls (Gemini 3.5 Flash); a play counts only where both verdicts
   agree and the outcome is visible in the clip.
4. **Render** the game reel and one reel per player with ffmpeg, and
   finalize the job.

## How it is triggered

Event-driven: creating a job row in Supabase fires a trigger that calls
the `processor-trigger` Cloud Run service, which starts an execution of
this worker as a **Google Cloud Run Job** within ~2 seconds. Cloud
Scheduler runs only a 15-minute safety sweep for stranded work. A
time-boxed claim fence makes overlapping executions safe.

## Deployment

Full runbook: **[DEPLOY.md](DEPLOY.md)** — image build, Secret Manager
setup, job creation/update, and the overlap/claim-fence safety model.
Secrets are entered interactively into Secret Manager; none live in
this repository (see `.env.example` for variable names only).

## Project structure

```
worker.js           Entry point: claim, slice, and advance jobs
lib/pipeline.js     Splice → triage → double-verified judging → render
lib/engine.js       Model calls via OpenRouter
lib/db.js           Supabase access (Postgres + Storage)
lib/ffmpeg.js       Cutting and rendering
lib/product.js      Tier rules shared with the backend
scripts/smoke.mjs   Smoke test (`npm run smoke`)
Dockerfile          Worker image for Cloud Run Jobs
```

## Companions

- Frontend: `sideline-reel` — https://sideline-frontend-y7rlydmpfa-uc.a.run.app
- Backend API: `sideline-reel-backend` — https://sideline-backend-y7rlydmpfa-uc.a.run.app
