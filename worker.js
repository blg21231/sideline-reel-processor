// SidelineReel processor service — the worker-tier engine.
//
// WHY THIS EXISTS (Dec 7, 2026): the app processes its own uploads,
// but it did so inside Vercel function invocations — 60s platform
// cap, ~46s of usable slice, one worker per job, batches gated on
// the remaining slice. A 10-minute clip took hours. This service is
// the SAME pipeline (lib/pipeline.js is a vendored copy of the
// backend's module — same window plan, prompts, models, and job-row
// contract) run by a runner with no slice budget: real parallelism
// (WORKER_CONCURRENCY) and double verification (DOUBLE_VERIFY)
// inside the pipeline copy.
//
// SHAPE: a batch job, not a server. One run scans sideline.jobs for
// work and advances every claimable job in a ROUND-ROBIN rotation —
// one bounded advance call per job per round — until the queue
// drains or the run budget expires, then exits. Cloud Scheduler
// fires it every minute; WORKER_LOOP=1 turns it into a long-lived
// poller for local use. Overlap is safe: the pipeline's claim fence
// (jobs.claim_expires_at, rotated on every persist, RELEASED at the
// end of every advance call) means two runners — or this runner and
// the app's own advance endpoints — can never work the same job at
// once; the loser stands down and the rotation moves on.
//
// WHY ROUND-ROBIN + A RUN BUDGET (Dec 7, 2026, Addendum 21): the
// original runner drained ONE job serially, checking its 50-min
// per-job budget only between advance calls that each carried a
// 30-min deadline — so a job needing >30 min of work straddled the
// 3600s Cloud Run task timeout and the execution was HARD-KILLED
// mid-call (both long executions in Bruce's three-game test died at
// ~63 min). A mid-call death is the one path that strands a claim:
// the fenced release at the end of advanceJob never runs, and the
// 15-min claim lapse then cost ~12–13 min of dead time per kill
// before another execution could resume the game. Short slices
// (WORKER_SLICE_MS, default 2 min — the pipeline persists per unit
// and was built for ~46s slices) plus a total run budget
// (WORKER_RUN_MAX_MS, default 45 min) mean an execution always
// exits cleanly, claims already released, and the next tick (≤1 min
// away) resumes instantly. Rotation also makes concurrency fair:
// several games in one run each progress every round instead of
// queueing behind one game's full budget.
//
// 402/429 POLICY: provider backpressure never burns a window. The
// pipeline parks backpressured windows without counting them as
// failures; this runner additionally backs off per job between
// advance calls whenever a call made no progress, and a job that
// hits its per-run budget is left in `processing` with all per-unit
// progress persisted — the next tick resumes it.

import { pathToFileURL } from "node:url";
import { db, supabaseConfigured } from "./lib/db.js";
import { advanceJob } from "./lib/pipeline.js";
import { judgeModelName, triageModelName } from "./lib/engine.js";

const int = (name, dflt) => {
  const n = parseInt(process.env[name] || "", 10);
  return Number.isFinite(n) && n > 0 ? n : dflt;
};

const CONFIG = {
  concurrency: int("WORKER_CONCURRENCY", 16),
  // Per advanceJob() call deadline. Short on purpose: the pipeline
  // persists after every unit and releases its claim at the end of
  // every call, so a 2-min slice loses nothing — and bounded calls
  // are what make rotation and clean exits possible. (The original
  // 30-min default is the value that let executions straddle the
  // task timeout; see the header.)
  sliceMs: int("WORKER_SLICE_MS", 2 * 60 * 1000),
  // Max ACTIVE time (summed advance-call durations) this run spends
  // on ONE job before rotating it out for a later tick.
  jobMaxMs: int("WORKER_JOB_MAX_MS", 50 * 60 * 1000),
  // Total wall-clock budget for one run (batch mode). On expiry the
  // runner stops the rotation and exits cleanly — nothing is
  // stranded, because every advance call already released its
  // claim. Must stay comfortably under the Cloud Run task timeout
  // (3600s in DEPLOY.md): startup (~1 min) + runMax + one in-flight
  // unit's overrun past its slice deadline (~4 min worst case).
  runMaxMs: int("WORKER_RUN_MAX_MS", 45 * 60 * 1000),
  maxJobsPerRun: int("WORKER_MAX_JOBS", 10),
  pollMs: int("WORKER_POLL_MS", 15000),
  loop: process.env.WORKER_LOOP === "1",
};

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const log = (...a) => console.log(new Date().toISOString(), "[processor]", ...a);

// A compact fingerprint of a job snapshot: if two consecutive
// advance calls return the same fingerprint, the last call did no
// durable work (claim held elsewhere, everything parked on
// backpressure, or a transport stall) and the runner backs off
// instead of hot-looping.
function progressKey(job) {
  const p = job.progress || {};
  const count = (o) => Object.keys(o || {}).length;
  return [
    job.status,
    job.stage,
    count(p.spliced),
    count(p.judged),
    count(p.triaged),
    p.makes || 0,
    p.triageStats?.triaged || 0,
    p.verifyStats?.windows || 0,
  ].join("|");
}

function sawBackpressure(job) {
  const p = job.progress || {};
  const text = `${p.lastJudgeError || ""} ${p.lastTriageError || ""} ${p.lastAdvanceError || ""}`;
  return /OpenRouter (402|429)|backpressure|in_flight_budget/i.test(text);
}

function newJobState(id) {
  return {
    id,
    lastKey: null,
    stalls: 0,
    backoffMs: 5000,
    backoffUntil: 0,
    activeMs: 0,
  };
}

function logDone(st, job) {
  const p = job.progress || {};
  log(
    `job ${st.id} DONE (${Math.round(st.activeMs / 1000)}s active this run) —`,
    `windows=${p.windowsTotal ?? "?"} makes=${p.makes ?? 0}`,
    p.verifyStats
      ? `double-verify: ${p.verifyStats.agreedMakes}/${p.verifyStats.firstPassMakes} first-pass makes agreed across ${p.verifyStats.windows} windows`
      : "double-verify: off"
  );
}

// The round-robin rotation: one bounded advance call per active job
// per round, until every job settles, rotates out at its per-job
// budget, stands down to another worker, or the run budget expires.
// Returns "drained" when the rotation empties, "budget" when the
// run budget cut it short (jobs remain, claims released).
async function runRotation(active, budgetStart) {
  while (active.size) {
    if (Date.now() - budgetStart >= CONFIG.runMaxMs) {
      log(
        `run budget (${Math.round(CONFIG.runMaxMs / 60000)}m) reached — exiting cleanly; ` +
          `${active.size} job(s) left processing with claims already released; the next tick resumes them`
      );
      return "budget";
    }
    let advancedAny = false;
    for (const st of [...active.values()]) {
      if (Date.now() - budgetStart >= CONFIG.runMaxMs) break;
      if (st.backoffUntil > Date.now()) continue;
      if (st.activeMs >= CONFIG.jobMaxMs) {
        log(
          `job ${st.id}: per-job budget (${Math.round(CONFIG.jobMaxMs / 60000)}m active) reached — ` +
            `rotating out; left processing, claim already released, next tick resumes it`
        );
        active.delete(st.id);
        continue;
      }
      const callStart = Date.now();
      let out = null;
      try {
        out = await advanceJob(st.id, { deadlineMs: CONFIG.sliceMs });
      } catch (e) {
        // advanceJob absorbs step failures itself; an escape here is
        // infrastructure-level (DB unreachable etc.) — treat it as a
        // no-progress call for this job and keep the rotation going
        // rather than killing the run.
        log(`job ${st.id}: runner error — ${String(e?.message || e).slice(0, 300)}`);
      }
      st.activeMs += Date.now() - callStart;
      advancedAny = true;
      if (!out) {
        log(`job ${st.id}: gone — dropping from rotation`);
        active.delete(st.id);
        continue;
      }
      const { job } = out;
      if (job.status === "done") {
        logDone(st, job);
        active.delete(st.id);
        continue;
      }
      if (job.status === "failed") {
        log(`job ${st.id} FAILED — ${String(job.progress?.lastAdvanceError || job.error || "see job row").slice(0, 300)}`);
        active.delete(st.id);
        continue;
      }
      const key = progressKey(job);
      if (key === st.lastKey) {
        // No durable progress on this call.
        st.stalls += 1;
        if (st.stalls >= 3 && job.claim_expires_at && new Date(job.claim_expires_at).getTime() > Date.now() + 60000) {
          // Repeatedly frozen AND a live claim sits on the row that
          // our own persists are not rotating — another worker owns
          // this job. Stand down; a later tick re-scans.
          log(`job ${st.id}: another worker holds the claim — standing down`);
          active.delete(st.id);
          continue;
        }
        const bp = sawBackpressure(job);
        const wait = bp ? st.backoffMs : Math.min(st.backoffMs, 5000);
        if (bp) st.backoffMs = Math.min(60000, st.backoffMs * 2);
        st.backoffUntil = Date.now() + wait;
        log(`job ${st.id}: no progress (stage=${job.stage}); backing off ${wait}ms${bp ? " (provider backpressure)" : ""}`);
      } else {
        st.lastKey = key;
        st.stalls = 0;
        st.backoffMs = 5000;
        st.backoffUntil = 0;
        // Progress is flowing; keep the cadence tight but not a hot
        // loop when this job is alone in the rotation. With several
        // jobs active, the other calls provide the spacing.
        if (active.size === 1) await sleep(250);
      }
    }
    if (active.size && !advancedAny) {
      // Every remaining job is in backoff — sleep until the earliest
      // one is due (bounded, and never past the run budget).
      const now = Date.now();
      const earliest = Math.min(...[...active.values()].map((s) => s.backoffUntil));
      const wait = Math.max(250, Math.min(earliest - now, 15000, budgetStart + CONFIG.runMaxMs - now));
      if (wait > 0) await sleep(wait);
    }
  }
  return "drained";
}

// Jobs that need work: queued, or processing without a live claim
// (a crashed worker's job, or one a previous run rotated out of —
// its claim was released at the end of its last advance call, so it
// is claimable again immediately).
async function scan() {
  const now = new Date().toISOString();
  return db.list(
    "jobs",
    `select=id,status,stage,updated_at&status=in.(queued,processing)&or=(claim_expires_at.is.null,claim_expires_at.lt.${now})&order=updated_at.asc&limit=${CONFIG.maxJobsPerRun}`
  );
}

async function main() {
  if (!supabaseConfigured()) {
    console.error("[processor] SUPABASE_URL and SUPABASE_SERVICE_ROLE_KEY must be set — see DEPLOY.md");
    process.exit(2);
  }
  if (!process.env.OPENROUTER_API_KEY) {
    console.error("[processor] OPENROUTER_API_KEY must be set — the pipeline has no fallback judge in the worker tier");
    process.exit(2);
  }
  log(
    `starting — concurrency=${CONFIG.concurrency} judge=${judgeModelName()} triage=${triageModelName()} ` +
      `slice=${Math.round(CONFIG.sliceMs / 1000)}s jobMax=${Math.round(CONFIG.jobMaxMs / 60000)}m ` +
      `runMax=${Math.round(CONFIG.runMaxMs / 60000)}m maxJobs=${CONFIG.maxJobsPerRun} loop=${CONFIG.loop}`
  );
  const runStarted = Date.now();
  const seen = new Set();
  let processed = 0;
  for (;;) {
    const jobs = await scan();
    const fresh = jobs.filter((j) => !seen.has(j.id));
    if (!fresh.length) {
      if (!CONFIG.loop) {
        log(
          jobs.length
            ? `no unserved jobs left this run (${processed} served; rotated-out work waits for the next tick) — exiting`
            : `queue drained (${processed} job(s) this run) — exiting`
        );
        return;
      }
      await sleep(CONFIG.pollMs);
      continue;
    }
    const active = new Map();
    for (const j of fresh) {
      if (processed >= CONFIG.maxJobsPerRun) break;
      seen.add(j.id);
      processed += 1;
      log(`job ${j.id}: picked up (status=${j.status}, stage=${j.stage || "chunking"})`);
      active.set(j.id, newJobState(j.id));
    }
    if (!active.size) {
      // Everything claimable was already served this run and the
      // per-run job cap is spent — remaining work waits for the
      // next tick.
      if (!CONFIG.loop) {
        log(`max jobs per run (${CONFIG.maxJobsPerRun}) reached — exiting; remaining work waits for the next tick`);
        return;
      }
      await sleep(CONFIG.pollMs);
      continue;
    }
    // Loop mode is a long-lived poller: each scan cycle gets a fresh
    // run-budget window. Batch mode budgets the whole run.
    const budgetStart = CONFIG.loop ? Date.now() : runStarted;
    const outcome = await runRotation(active, budgetStart);
    if (!CONFIG.loop && outcome === "budget") return; // runRotation already logged why
    if (!CONFIG.loop && processed >= CONFIG.maxJobsPerRun) {
      log(`max jobs per run (${CONFIG.maxJobsPerRun}) reached — exiting; remaining work waits for the next tick`);
      return;
    }
    // Otherwise loop: re-scan — jobs may have arrived (or become
    // claimable) while this rotation was working.
  }
}

// Run only when invoked directly (`node worker.js`) — importing this
// module (the smoke test does) must not start processing.
if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  main().catch((e) => {
    console.error("[processor] fatal:", e?.stack || e);
    process.exit(1);
  });
}
