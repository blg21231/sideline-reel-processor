// In-app pipeline — the product processes its own uploads, end to
// end, with no external driver (Dec 4, 2026, governing spec).
//
// Design (single-pass, parallel-batch):
//   1. chunking  — resolve duration, lay out the window plan
//      (15s windows on a 10s stride over the master).
//   2. splicing  — cut every window out of the master MECHANICALLY
//      (ffmpeg stream copy over HTTP range requests against a signed
//      master URL; the master is never re-encoded or downloaded) and
//      store the clips under the owner's pipeline/ prefix.
//   3. judging   — TWO stages (Dec 7, 2026 finish build). TRIAGE:
//      every spliced window is screened by the fast model
//      (google/gemini-3.1-flash-lite, native video on the raw clip)
//      under a recall-first standard — "could this window contain
//      a score?" Non-candidates settle immediately. VERIFY: only
//      candidates are rendered as hoop-region zoom views (a
//      two-panel crop of the court's upper band) and judged by the
//      stronger model (google/gemini-3.5-flash) under the
//      precision-first standard: positive evidence required (ball
//      visibly through the hoop, or a scoreboard increment in the
//      same clip); borderline is OUT. Verified makes are the
//      segments, full stop — a shorter true reel beats a longer
//      padded one. The Dec 4 single-pass design ran the strong
//      model on every window (~40s/call) and a full game could not
//      finish; triage is what makes it finishable.
//   4. finalizing — dedupe overlapping windows' double-reports of
//      the same play, rebuild player reels, stamp the poster.
//   5. rendering — standalone MP4s playback serves: one clip per
//      moment, the compiled game reel, one compiled reel per player.
//
// State lives in jobs.stage / jobs.progress; each advanceJob() call
// does a bounded slice of work inside its deadline, persists after
// every unit, and returns. Drivers, both part of the app itself:
// POST /jobs/:id/advance (frontend polling) and the cron/advance-all
// chain (started at job creation; the daily Vercel Cron is a backstop
// sweep — this Hobby team cannot deploy sub-daily crons, deploy error
// Dec 4, 2026, so the self-chain carries between-tick progress).
//
// =====================================================================
// WORKER-TIER COPY (processor-service, Dec 7, 2026) — READ THIS FIRST.
// This file is a VENDORED COPY of the backend's lib/pipeline.js, run
// by the standalone processing service (../worker.js) on Google
// Cloud Run Jobs instead of inside Vercel function slices. The
// judging itself — window plan, tier scope cap, prompts, models,
// triage → zoom → strict verify flow, finalize/render steps, the
// job-row contract, claim fencing — is byte-identical to production
// EXCEPT for the four deltas below, each marked WORKER DELTA inline:
//   1. Batch widths come from WORKER_CONCURRENCY (default 16)
//      instead of the slice-tuned constants.
//   2. CLAIM_MS defaults to 15 minutes (WORKER_CLAIM_MS): a worker
//      run is long, and persists still rotate/extend the claim, so
//      the longer lapse only matters for a worker that truly died.
//   3. DOUBLE VERIFY (DOUBLE_VERIFY, default on): every candidate
//      window gets TWO independent strict-judge calls and counts as
//      a make only where BOTH verdicts overlap (judgeWindowDoubleVerified).
//   4. The runner passes a bounded per-call deadline (its
//      round-robin slice, WORKER_SLICE_MS, default 2 min — far
//      beyond any single unit, and every unit persists as it
//      settles), so the per-slice budget gates below bind only at
//      slice boundaries between units; 402/429 backpressure still
//      parks windows (never burns them) and the runner backs off
//      and retries between advance calls.
// If production pipeline logic changes, re-vendor and re-apply the
// deltas — do not let the copies drift silently.
// =====================================================================

import { readFileSync, unlinkSync } from "node:fs";
import { db, createSignedDownload, uploadObject, removeObjects, listStorageObjects } from "./db.js";
import { judgeScoresFromVideo, triageWindowFromVideo, videoEngineName, judgeModelName, triageModelName } from "./engine.js";
import { finalizeReels, withPlayerFallback, slugify, playerKeyOf, reelPlayerKey } from "./product.js";
import * as ff from "./ffmpeg.js";

const WINDOW_LEN = 15; // seconds per spliced window
const STRIDE = 10; // 5s overlap: a score cannot hide in a seam
const CAP_FREE_S = 1800; // Free tier scope (PRD, restored Dec 7, 2026): analysis covers the first 30 minutes of a game — windows starting at or past the cap are out of scope, settled as cappedOut, never spliced or judged.
const CAP_PREMIUM_S = 10800; // Premium tier scope (PRD): full games up to 3 hours.
const CAP_S = CAP_FREE_S; // fallback when the owner's tier cannot be resolved. The per-job cap is resolved from the upload owner's profile in advanceJob (ctx.capS) and recorded as progress.capSeconds; the scope is stated plainly in the product copy — nothing is silently truncated.
function capForOwner(isPremium) { return isPremium ? CAP_PREMIUM_S : CAP_FREE_S; }
// --- Parallelism + budget tuning (optimization pass, Dec 4, 2026) ---
// Every advance call is a 46s slice of a 60s function. Work inside a
// call is parallel wherever the unit is independent; each unit's
// outcome persists as it settles, so a platform kill loses at most
// the units still in flight. Tune here, nowhere else.
// WORKER DELTA 1: batch widths derive from WORKER_CONCURRENCY
// (default 16) — the worker has no 46s slice to protect, so batches
// are sized by the provider budget the operator chooses, not by a
// function deadline. 402/429 backpressure remains the safety valve:
// verify parks the window for the pass (never burns a retry) and
// triage halves its persisted width, exactly as production.
const WORKER_CONCURRENCY = Math.max(2, parseInt(process.env.WORKER_CONCURRENCY || "16", 10) || 16);
const SPLICE_BATCH = WORKER_CONCURRENCY; // concurrent cuts per splice batch (stream-copy cuts are network-bound)
const ZOOM_PARALLEL = Math.max(2, Math.min(4, Math.floor(WORKER_CONCURRENCY / 3))); // concurrent hoop-zoom renders (CPU-bound encodes; the Cloud Run job's CPU allocation in DEPLOY.md is sized for this)
const JUDGE_BATCH = WORKER_CONCURRENCY; // concurrent verify windows per batch; with DOUBLE_VERIFY each window is two sequential judge calls, and 402s park rather than burn (see runVerifyBatch)
const CLIP_RENDER_PER_PASS = 60; // incremental moment-clip renders per judging pass — no slice to starve, so render every pending clip
const TRIAGE_BATCH_START = WORKER_CONCURRENCY; // concurrent triage calls — the starting width; the pass adapts it (see TRIAGE_BATCH_MIN/MAX) and persists it in progress.triageBatch
const TRIAGE_BATCH_MAX = WORKER_CONCURRENCY; // a fully clean triage batch grows the width by 1, up to here
const TRIAGE_BATCH_MIN = 2; // provider backpressure (402/429) halves the width, never below here; parked windows retry next pass without burning retries
const TRIAGE_BATCH_MIN_BUDGET_MS = 26000; // the FIRST triage batch of a pass (30s call timeout) only starts with this much slice left
const TRIAGE_BATCH_NEXT_MIN_BUDGET_MS = 12000; // subsequent triage batches in the same pass — per-settle persists protect settled windows, so a shorter gate is safe (lowered Dec 7, 2026 final fix pass: 22s yielded ~one batch per ~46s slice)
const JUDGE_BATCH_MIN_BUDGET_MS = 40000; // the FIRST judge batch of a pass (40s call timeout) only starts with this much slice left
const JUDGE_BATCH_NEXT_MIN_BUDGET_MS = 28000; // subsequent batches in the same pass: per-settle persists (fix build #1) mean a platform kill loses only the calls still in flight, which retry cleanly next advance — the all-or-nothing persist that made a late batch catastrophic no longer exists, so later batches may start on a shorter budget and judging stops alternating render-only / judge-only advances
const VERIFY_EARLY_DRAIN_MIN = 4; // verify early-drain threshold: once this many triage candidates sit unsettled by the strict pass, verification starts draining in partial batches (gate 1 below) instead of waiting for a full JUDGE_BATCH of zoom-ready candidates to accumulate — the interleave that keeps highlights landing throughout the judging stage rather than only after the triage wave (Dec 7, 2026)
const PARTIAL_REEL_EVERY = 5; // re-render the partial game reel after this many NEW rendered makes
const PARTIAL_REEL_MIN_BUDGET_MS = 20000; // a partial-reel render (stream-copy concat of short clips) only starts with this much slice left
const ZOOM_MIN_BUDGET_MS = 30000; // a zoom-render batch only starts with this much slice left
const CLIP_RENDER_MIN_BUDGET_MS = 22000; // an incremental clip render only starts with this much slice left
const MAX_ITEM_FAILURES = 3; // per window: a persistently failing window is skipped, never fatal alone
const TMP = (name) => `/tmp/sr-${name}`;

const nowIso = () => new Date().toISOString();
const round1 = (n) => Math.round(n * 10) / 10;

// The window plan for a game: offsets on the stride, scoped to the
// tier cap (only windows starting before the owner's cap), with
// the sub-second tail clamp — a sliver window can hold no score and
// cuts unreliably, so it is never laid.
function planOffsets(duration, capS = CAP_S) {
  const offsets = [];
  const end = Math.min(duration, capS);
  for (let o = 0; o < end; o += STRIDE) {
    if (o > 0 && duration - o < 1) break;
    offsets.push(o);
  }
  return offsets;
}

// How many windows the game WOULD have without the cap — recorded
// on capped jobs (windowsTotalFull) so progress and the report stay
// honest about what the cap set aside.
function fullWindowCount(duration) {
  let n = 0;
  for (let o = 0; o < duration; o += STRIDE) {
    if (o > 0 && duration - o < 1) break;
    n++;
  }
  return n;
}

// Lazy scope-cap application for jobs whose progress was written
// before the cap existed (in-flight across this deploy — e.g. the
// Nashua job, planned at 349 windows): offsets at/past the cap are
// settled as cappedOut so no stage waits on them, windowsTotal
// becomes the in-scope count, and the uncapped count is preserved
// in windowsTotalFull. Idempotent; mutations ride the next persist.
function applyScopeCap(ctx) {
  const p = ctx.job.progress;
  if (p.capApplied) return;
  const capS = ctx.capS || CAP_S;
  p.capApplied = true;
  p.capSeconds = capS;
  if (p.cappedOut) return; // chunking under the new code recorded it
  p.cappedOut = {};
  const duration = Number(p.durationS);
  if (Number.isFinite(duration) && duration > capS) {
    for (let o = capS; o < duration; o += STRIDE) p.cappedOut[o] = true;
    const inScope = planOffsets(duration, capS).length;
    if (p.windowsTotal && p.windowsTotal > inScope) {
      p.windowsTotalFull = p.windowsTotal;
      p.windowsTotal = inScope;
    }
  }
}

// Rate samples for the client's ETA line: {t, s, j, n} points —
// per-stage counts (s = spliced, j = judged; n = s + j, kept for
// backward compat) — kept in progress and only appended when a
// stage count actually moved. Per-stage counts are load-bearing:
// the upload page derives its ETA per stage from each stage's own
// cumulative rate, so a stage change must never re-derive the
// estimate from the other stage's speed (the Dec 7, 2026 whipsaw:
// ~18 min while splicing flipped to ~84 min the moment slow
// judging produced its first samples). The array is capped high
// enough (240) that a capped job's full run fits (60 splice + 60
// judge moves max), so the FIRST point of each stage survives —
// the client computes cumulative rates from first to last point.
function sampleRate(ctx) {
  const p = ctx.job.progress;
  const s = Object.keys(p.spliced || {}).length;
  const j = Object.keys(p.judged || {}).length;
  const arr = p.rateSamples || (p.rateSamples = []);
  const last = arr[arr.length - 1];
  if (!last || last.s !== s || last.j !== j) {
    arr.push({ t: Date.now(), s, j, n: s + j });
    if (arr.length > 240) arr.splice(0, arr.length - 240);
  }
}

function snapshot(job) {
  return { job, stage: job.stage || null, progress: job.progress || {} };
}

// Thrown when a worker's writes are fenced out because another
// worker holds the claim now. NOT an error: the job is being
// worked by its rightful owner; this worker simply stands down.
class ClaimLostError extends Error {
  constructor() {
    super("job claim lost to another worker");
    this.claimLost = true;
  }
}

async function persist(ctx, patch = {}) {
  const terminal = ctx.job.status === "done" || ctx.job.status === "failed";
  // CLAIM-FENCED WRITE: the PATCH only matches while the row still
  // carries THIS worker's claim value (ctx.claimValue). The old
  // unconditional persist + unconditional claim release were the
  // actual concurrency hole (root-caused Dec 4, 2026, after hours
  // of "missing file" churn): any advance that ran past CLAIM_MS
  // without persisting (long judge batch, platform throttling)
  // lapsed its claim; a successor claimed and worked; then the
  // stale worker's persist overwrote the successor's progress with
  // its own stale copy (judged flags flipped back, segments
  // re-judged and re-cleared) and its unconditional release nulled
  // the successor's LIVE claim, admitting a third worker. Every
  // write is now fenced on the claim value, and each successful
  // persist rotates the value (and extends the claim).
  const nextClaim = terminal ? null : new Date(Date.now() + CLAIM_MS).toISOString();
  const query = ctx.claimValue
    ? `id=eq.${ctx.job.id}&claim_expires_at=eq.${ctx.claimValue}`
    : `id=eq.${ctx.job.id}`;
  const row = await db.update("jobs", query, {
    stage: ctx.job.stage,
    progress: ctx.job.progress,
    status: ctx.job.status,
    claim_expires_at: nextClaim,
    updated_at: nowIso(),
    ...patch,
  });
  if (!row) throw new ClaimLostError();
  // IDENTITY-PRESERVING MERGE (Dec 7, 2026, Addendum 19): the row
  // db.update returns is a freshly parsed echo. Assigning it to
  // ctx.job (the old `ctx.job = row`) orphaned every reference the
  // stage functions captured before the first persist of a pass —
  // `const p = job.progress` in judgePass / stepSplicing / the
  // sweep — so each pass landed only its FIRST batch's first
  // settle: later mutations went to the orphaned object and the
  // next persist silently wrote the echo over them (measured live:
  // 4 triage settles recorded of ~40 attempted in 30 min on a
  // 349-window job, while batch cleanup still deleted the chunks
  // of the "lost" settles — the missing-chunk/resplice churn).
  // Merge the echo's scalar fields into the LIVE job object and
  // re-attach the LIVE progress object (identical to what was just
  // sent), so every captured reference stays authoritative for the
  // whole advance. The claim fence above is untouched.
  const workingProgress = ctx.job.progress;
  Object.assign(ctx.job, row);
  ctx.job.progress = workingProgress;
  if (!terminal) ctx.claimValue = nextClaim;
  return ctx.job;
}

async function failJob(ctx, err) {
  ctx.job.status = "failed";
  ctx.job.stage = "failed";
  try {
    await persist(ctx, { error: String(err?.message || err).slice(0, 500), engine: videoEngineName() });
  } catch {
    // best effort: the original error is what matters
  }
}

const chunkPathFor = (job, offset) => `${job.user_id}/pipeline/${job.id}/win-${offset}.mp4`;

// Upload a pipeline working file and VERIFY it is really there
// (signable) before any job state records it. A platform kill
// mid-upload can leave an object catalogued in Storage listings
// but absent at read time (sign/download 404 NoSuchKey) — the
// pipeline then churned on "missing" files that listings showed
// as present (Dec 4, 2026). One in-unit re-upload; if it still
// isn't signable, the unit fails and retries cleanly next advance.
async function uploadVerified(path, buf, contentType) {
  await uploadObject(path, buf, contentType);
  try {
    await createSignedDownload(path, 60);
  } catch {
    await uploadObject(path, buf, contentType);
    await createSignedDownload(path, 60);
  }
}

// ---------------- chunking ----------------
async function stepChunking(ctx) {
  const { job, upload } = ctx;
  let duration = upload.duration_s != null ? Number(upload.duration_s) : null;
  if (!duration || !Number.isFinite(duration)) {
    duration = round1(await ff.probeDuration(ctx.masterUrl));
    await db.update("uploads", `id=eq.${upload.id}`, { duration_s: duration });
    upload.duration_s = duration;
  }
  const capS = ctx.capS || CAP_S;
  const offsets = planOffsets(duration, capS);
  // Windows the cap sets aside (offsets at/past the owner's tier cap):
  // recorded so the scope is explicit in the job's own state, never silent.
  const cappedOut = {};
  if (duration > capS) {
    for (let o = capS; o < duration; o += STRIDE) cappedOut[o] = true;
  }
  job.progress = {
    ...job.progress,
    durationS: duration,
    windowsTotal: offsets.length,
    windowsTotalFull: fullWindowCount(duration),
    capSeconds: capS,
    capApplied: true,
    cappedOut, // offset -> true for windows beyond the owner's tier scope
    spliced: {}, // offset -> storage path
    spliceFailures: {},
    windowsFailed: 0,
    judged: {}, // offset -> true (settled: triage said no, or verify reached a verdict, or the window exhausted)
    judgeFailures: {},
    renderFailures: {},
    triaged: {}, // offset -> {team, number} tentative attribution for windows triage passed to verify
    triageFailures: {},
    triageStats: { triaged: 0, candidates: 0 }, // two-stage funnel counters (additive; older jobs lazy-init them in judgePass)
    triageBatch: TRIAGE_BATCH_START, // adaptive triage concurrency, persisted so it survives across advances
    rateSamples: [], // {t, s, j, n} per-stage points for the client's ETA line
    makes: 0,
  };
  job.stage = "splicing";
  ctx.transitioned = true;
  await persist(ctx);
}

// ---------------- splicing ----------------
async function spliceWindow(ctx, offset) {
  const { job } = ctx;
  const duration = job.progress.durationS;
  const len = Math.min(WINDOW_LEN, duration - offset);
  const tmp = TMP(`${job.id}-win-${offset}.mp4`);
  const path = chunkPathFor(job, offset);
  try {
    try {
      await ff.cutCopy(ctx.masterUrl, offset, len, tmp);
    } catch (copyErr) {
      // FALLBACK (Dec 8, 2026): stream-copy cuts fail outright on
      // damaged or irregularly-encoded source regions (observed on
      // a YouTube-sourced full-game replay: whole offset ranges
      // failed every copy attempt while clean regions cut fine).
      // A decode-and-re-encode cut (renderClip) tolerates those
      // regions — it seeks by decoding rather than trusting GOP /
      // keyframe structure — so retry the window that way before
      // counting a failure. Same span, same output contract.
      await ff.renderClip(ctx.masterUrl, offset, len, tmp, { timeoutMs: 120000 });
    }
    await uploadVerified(path, readFileSync(tmp), "video/mp4");
    return path;
  } catch (e) {
    // The object may have LANDED despite the error: the recorded
    // splice failures on the Dec 4, 2026 Nashua job were transport
    // noise ("fetch failed") during/after upload, and ALL 15 of its
    // "failed" windows were later found present in storage — the
    // pipeline had parked real film as failed. Storage is the
    // truth (the same sign check uploadVerified trusts): if the
    // object signs, the splice succeeded — adopt it instead of
    // burning one of the window's bounded attempts.
    try {
      await createSignedDownload(path, 60);
      return path;
    } catch {
      throw e;
    }
  } finally {
    try { unlinkSync(tmp); } catch {}
  }
}

// ADOPTION SWEEP: before the splice stage declares any window
// failed, ask STORAGE which of the missing windows are actually
// there. Uploads that landed under a transport error (see
// spliceWindow) are adopted into the spliced map; only windows
// storage itself disowns stay parked. Runs once per distinct
// missing-set (signature in progress), so it costs one boundary
// pass, not an advance tax. This is also what heals jobs written
// by earlier builds — e.g. the Nashua job's 15 parked windows,
// every one of them present in storage.
//
// Dec 7, 2026 (worker-ownership pass) — three structural fixes:
//  1. NO-STATE SKIP. A job that has never cut, failed, or flagged
//     a window has nothing to recover: the sweep is a provable
//     no-op and is skipped outright. This is load-bearing, not an
//     optimization — the sweep persists only ADOPTED clips, so a
//     deadline-cut sweep on a fresh job left nothing behind and
//     restarted from window 0 on every advance. At 186 windows
//     that restart cost exceeded any single slice, and a fresh
//     job driven in slices sat at spliced=0 forever (Bruce's
//     Dec 7, 2026 test job ac8da0ed, hard-stuck under page
//     driving).
//  2. LIST FIRST. Existence for the whole chunk folder is
//     answered by the storage LIST API (one paginated call set,
//     ~1s for hundreds of objects) instead of per-window sign
//     checks. A sign check on a MISSING object costs ~12s —
//     createSignedDownload retries a 404 four times with backoff,
//     a policy that protects just-uploaded clips during judging
//     but made the sweep the pipeline's slowest stage (349
//     windows ≈ 8 min on the worker). Adopt-on-found semantics
//     are unchanged: a window is adopted iff its object is in
//     the bucket. If listing fails, the sweep falls back to the
//     original per-window sign checks, pooled at
//     SWEEP_CONCURRENCY.
//  3. SWEEP-COMPLETE MARKER + VISIBLE STAGE. A completed sweep
//     records progress.sweepCompleteFor (the missing-set
//     signature) and never re-runs for that set. While a real
//     sweep runs, job.stage reads "preparing" (STAGE_STEPS routes
//     it back to the splicing step) so the upload page shows
//     "Preparing your game…" instead of a splicing label frozen
//     at 0.
const SWEEP_CONCURRENCY = 16; // fallback sign-check lanes when the storage listing is unavailable

async function adoptionSweep(ctx, all) {
  // NOTE on references: persist() REPLACES ctx.job with the row
  // PostgREST returns, so any job/progress reference captured
  // before a persist is orphaned by it — mutations to the orphan
  // are silently dropped by the next persist. This function
  // therefore reads ctx.job / ctx.job.progress FRESH after every
  // persist and never carries a captured reference across one.
  // (First version of this sweep restored job.stage on a captured
  // reference; the restore never landed and jobs sat labeled
  // "preparing" while judging ran — Dec 7, 2026.)
  const p0 = ctx.job.progress;
  const missing = all.filter((o) => !p0.spliced[o]);
  if (!missing.length) return;
  const sig = missing.join(",");
  if (p0.sweepCompleteFor === sig || p0.lastSweepSignature === sig) return;
  const hasRecoveryState =
    Object.keys(p0.spliced || {}).length > 0 ||
    Object.keys(p0.spliceFailures || {}).length > 0 ||
    (p0.spliceErrors && Object.keys(p0.spliceErrors).length > 0) ||
    (p0.chunkMissing && Object.keys(p0.chunkMissing).length > 0) ||
    (Array.isArray(p0.spliceParked) && p0.spliceParked.length > 0);
  if (!hasRecoveryState) {
    // Fresh job: nothing was ever cut or attempted, so there is
    // nothing in storage to adopt. Mark the sweep complete for
    // this missing set so later passes skip it too; the splice
    // loop creates the state a future sweep would recover.
    p0.sweepCompleteFor = sig;
    p0.lastSweepSignature = sig;
    return;
  }
  const prevStage = ctx.job.stage;
  ctx.job.stage = "preparing";
  await persist(ctx);
  let completed;
  try {
    completed = await runSweepChecks(ctx, missing);
  } finally {
    if (ctx.job.stage === "preparing") {
      ctx.job.stage = prevStage && prevStage !== "preparing" ? prevStage : "splicing";
    }
  }
  // The marker is recorded only for a COMPLETED sweep — a
  // deadline-cut sweep keeps the adoptions it made (persisted in
  // runSweepChecks) but runs again next advance for the rest.
  if (completed) {
    ctx.job.progress.sweepCompleteFor = sig;
    ctx.job.progress.lastSweepSignature = sig;
  }
  await persist(ctx);
}

// Run one sweep's existence checks and adopt what storage
// confirms. Returns true when every missing window was resolved
// (adopted, or authoritatively absent from the bucket); false
// when the deadline cut the fallback path short.
async function runSweepChecks(ctx, missing) {
  // Fresh post-persist references (see the note in adoptionSweep):
  // adoptions must land on the progress object the NEXT persist
  // will serialize, i.e. the current ctx.job.progress.
  const job = ctx.job;
  const p = ctx.job.progress;
  const adopt = (o) => {
    p.spliced[o] = chunkPathFor(job, o);
    delete p.spliceFailures[o];
    if (p.spliceErrors) delete p.spliceErrors[o];
  };
  // Fast path: the bucket's own index for this job's chunk
  // folder answers every window in one paginated call set.
  try {
    const prefix = `${job.user_id}/pipeline/${job.id}/`;
    const present = new Set();
    for (let offset = 0; offset < 10000; offset += 1000) {
      const names = await listStorageObjects(prefix, { limit: 1000, offset });
      for (const n of names) present.add(n);
      if (names.length < 1000) break;
    }
    for (const o of missing) if (present.has(`win-${o}.mp4`)) adopt(o);
    await persist(ctx);
    return true;
  } catch {
    // Listing unavailable — fall back to per-window sign checks.
  }
  let idx = 0;
  let cutShort = false;
  const lanes = Array.from({ length: Math.min(SWEEP_CONCURRENCY, missing.length) }, async () => {
    while (idx < missing.length) {
      if (Date.now() > ctx.deadline) { cutShort = true; return; }
      const o = missing[idx++];
      const found = await createSignedDownload(chunkPathFor(job, o), 60).then(
        () => true,
        () => false
      );
      if (found) adopt(o);
    }
  });
  await Promise.allSettled(lanes);
  await persist(ctx);
  return !cutShort && idx >= missing.length;
}

// RE-VERIFY FLAGGED CHUNKS: a judging call that hits a storage
// "not found" no longer drops the window from the spliced map —
// it flags it in progress.chunkMissing (the spliced count must
// never go backwards). Before any flagged window is re-cut, ask
// storage: if the clip signs, it exists — clear the flag and
// never re-cut it. Only clips storage actually disowns stay
// flagged, and the splice loop re-cuts those to the same
// deterministic path, so the spliced entry (and its count) never
// changes either way.
async function reverifyFlaggedChunks(ctx, all) {
  const { job } = ctx;
  const p = job.progress;
  p.chunkMissing = p.chunkMissing || {};
  const flagged = all.filter((o) => p.chunkMissing[o]);
  if (!flagged.length) return;
  const checks = await Promise.allSettled(
    flagged.map((o) => createSignedDownload(chunkPathFor(job, o), 60))
  );
  let cleared = false;
  checks.forEach((c, i) => {
    if (c.status === "fulfilled") {
      delete p.chunkMissing[flagged[i]];
      cleared = true;
    }
  });
  if (cleared) await persist(ctx);
}

async function stepSplicing(ctx) {
  const { job } = ctx;
  const p = job.progress;
  const duration = p.durationS;
  applyScopeCap(ctx); // in-flight jobs planned before the cap settle their beyond-cap windows here
  const all = planOffsets(duration, ctx.capS); // in-scope windows only — beyond-cap windows are never spliced
  // Heal first: windows an earlier pass (or an earlier build)
  // recorded as failed may be sitting in storage — adopt them
  // before any window is treated as missing.
  await adoptionSweep(ctx, all);
  p.chunkMissing = p.chunkMissing || {};
  p.judged = p.judged || {};
  // A window needs cutting when it was never spliced, or when its
  // chunk was flagged missing during judging and re-verification
  // (below, each iteration) confirmed storage disowns it.
  const needsCut = (o) => !p.spliced[o] || p.chunkMissing[o];
  // Windows that failed IN THIS ADVANCE: excluded from later batch
  // selection in the same advance (Dec 8, 2026). Without this, a
  // run of consecutive bad windows headed the todo list every time,
  // each advance burned its whole slice re-failing the same batch
  // and returned "no progress" — later clean windows were never
  // attempted and the stage crawled. Failure counts still increment
  // once per advance per window, so parking stays bounded exactly
  // as before; the advance just also tries the rest of the game.
  const skipThisAdvance = new Set();
  while (true) {
    await reverifyFlaggedChunks(ctx, all);
    const todo = all.filter((o) => needsCut(o) && !skipThisAdvance.has(o) && (p.spliceFailures[o] || 0) < MAX_ITEM_FAILURES);
    const givenUp = all.filter((o) => needsCut(o) && (p.spliceFailures[o] || 0) >= MAX_ITEM_FAILURES);
    if (!todo.length) {
      // Nothing attemptable this advance. If un-parked windows are
      // stranded only because they failed earlier in THIS advance,
      // the stage is NOT complete — return and let the next advance
      // retry them; parking/completion below is only for windows
      // that exhausted their bounded attempts.
      const stranded = all.filter((o) => needsCut(o) && (p.spliceFailures[o] || 0) < MAX_ITEM_FAILURES);
      if (stranded.length) return;
      // The stage completes WITHOUT the parked windows — no stage
      // may wait forever on a single window. The parked set is
      // recorded with its errors, not silently dropped.
      p.windowsFailed = givenUp.length;
      p.spliceParked = givenUp.map((o) => ({
        offset: o,
        error: (p.spliceErrors && p.spliceErrors[o]) || "splice failed",
      }));
      // A flagged window that could not be re-cut within its
      // bounded attempts settles as judged-empty, so judging never
      // bounces on it forever; its spliced count stands (it WAS
      // cut — the loss is recorded in spliceParked, not hidden).
      for (const o of givenUp) if (p.chunkMissing[o]) p.judged[o] = true;
      break;
    }
    if (Date.now() > ctx.deadline) return;
    const batch = todo.slice(0, SPLICE_BATCH);
    const results = await Promise.allSettled(batch.map((o) => spliceWindow(ctx, o)));
    let progressed = false;
    for (let i = 0; i < batch.length; i++) {
      if (results[i].status === "fulfilled") {
        p.spliced[batch[i]] = results[i].value;
        delete p.chunkMissing[batch[i]]; // re-cut landed at the same deterministic path
        progressed = true;
      } else {
        p.spliceFailures[batch[i]] = (p.spliceFailures[batch[i]] || 0) + 1;
        skipThisAdvance.add(batch[i]);
        p.lastSpliceError = String(results[i].reason?.message || results[i].reason).slice(0, 300);
        p.spliceErrors = p.spliceErrors || {};
        p.spliceErrors[batch[i]] = p.lastSpliceError;
      }
    }
    sampleRate(ctx);
    await persist(ctx);
    if (!progressed) continue; // this batch failed; later batches in the same advance still get their attempt (skip set above)
    // STAGE OVERLAP: don't wait for the whole game to splice before
    // judging starts — judge whatever is already cut while later
    // windows keep splicing. judgePass self-gates on the remaining
    // budget, so this is a no-op when the slice is nearly spent.
    await judgePass(ctx);
    if (ctx.resplice) {
      // A judged window's chunk was flagged missing from storage:
      // loop around — the splice loop re-verifies it and re-cuts
      // only if storage actually disowns it.
      ctx.resplice = false;
      continue;
    }
  }
  if (!Object.keys(p.spliced).length) throw new Error("every window failed to splice");
  // Splicing is complete. If the overlap pass already judged every
  // window, skip the judging stage entirely; otherwise hand off.
  const judgedDone = await judgePass(ctx);
  if (ctx.resplice) {
    // The final overlap pass flagged a vanished chunk — splicing
    // is not actually complete until it is re-verified. Stay in the
    // stage; the next advance re-splices the missing window.
    ctx.resplice = false;
    return;
  }
  if (judgedDone) await maybeRenderPartialReel(ctx, { force: true });
  job.stage = judgedDone ? "finalizing" : "judging";
  ctx.transitioned = true;
  await persist(ctx);
}

// ---------------- judging (two stages: triage → verify) ----------------
// Two persisted sub-steps per window, so no single unit can outrun
// an invocation: (1) render the hoop-zoom view of the spliced clip
// and store it (progress.zoomReady), (2) the judging model call on
// the stored zoom. A killed invocation loses at most the unit in
// flight; everything before it is already persisted.
async function renderZoomForWindow(ctx, offset) {
  const { job } = ctx;
  const p = job.progress;
  const chunkPath = p.spliced[offset];
  const zoomTmp = TMP(`${job.id}-zoom-${offset}.mp4`);
  const zoomPath = `${job.user_id}/pipeline/${job.id}/zoom-${offset}.mp4`;
  try {
    const chunkUrl = await createSignedDownload(chunkPath, 3600);
    // The encode must fit INSIDE this advance's remaining budget:
    // a render that outlives the invocation takes its persist down
    // with it and is simply re-rendered next advance (the Dec 4,
    // 2026 smoke churn). Fail fast and retry next slice instead.
    const timeoutMs = Math.max(12000, Math.min(25000, ctx.deadline - Date.now() - 6000));
    await ff.renderZoomComposite(chunkUrl, zoomTmp, { timeoutMs });
    await uploadVerified(zoomPath, readFileSync(zoomTmp), "video/mp4");
    return zoomPath;
  } finally {
    try { unlinkSync(zoomTmp); } catch {}
  }
}

// ---- WORKER DELTA 3: double verification ----
// The Dec 7, 2026 verdict test on the single-call design: of the
// first three "Made basket" highlights, two were false positives.
// The worker tier's accuracy lever is agreement: every candidate
// window gets TWO independent strict-judge calls (same model, same
// prompt, separate requests, run sequentially so a backpressure
// error on the first call never wastes the second), and a segment
// counts as a make ONLY if both calls report a score whose brackets
// overlap. Segments come from the FIRST call (the second call is a
// vote, not a source); agreement is recorded in progress.verifyStats
// so the funnel stays auditable. If either call throws (402/429
// included), the window rejects into runVerifyBatch's normal
// handling — parked or retried, never settled on one opinion.
// DOUBLE_VERIFY=off restores the production single-call behavior.
export const DOUBLE_VERIFY = !/^(0|false|off|no)$/i.test(process.env.DOUBLE_VERIFY || "on");

// The segments of `a` that at least one segment of `b` corroborates
// (brackets overlap in clip-local seconds). Pure; unit-tested in
// scripts/smoke.mjs.
export function intersectVerdicts(a, b) {
  return a.filter((x) => b.some((y) => x.start_s < y.end_s && y.start_s < x.end_s));
}

async function judgeWindowDoubleVerified(ctx, zoomUrl, len) {
  const { job } = ctx;
  const p = job.progress;
  const call = () =>
    judgeScoresFromVideo({ videoUrl: zoomUrl, prompt: job.prompt, duration: len }).then(
      (r) => r.segments
    );
  const first = await call();
  if (!DOUBLE_VERIFY) return first;
  p.verifyStats = p.verifyStats || { windows: 0, firstPassMakes: 0, agreedMakes: 0 };
  p.verifyStats.windows += 1;
  p.verifyStats.firstPassMakes += first.length;
  if (!first.length) return first; // empty ∩ anything is empty — save the second call
  const second = await call();
  const agreed = intersectVerdicts(first, second);
  p.verifyStats.agreedMakes += agreed.length;
  return agreed;
}

async function judgeZoomedWindow(ctx, offset) {
  const { job, upload } = ctx;
  const p = job.progress;
  const duration = p.durationS;
  const len = Math.min(WINDOW_LEN, duration - offset);
  const zoomPath = p.zoomReady[offset];
  const zoomUrl = await createSignedDownload(zoomPath, 3600);
  const segments = await judgeWindowDoubleVerified(ctx, zoomUrl, len);
  const shifted = segments
    .map((s) => ({
      ...s,
      start_s: round1(s.start_s + offset),
      end_s: round1(Math.min(duration, s.end_s + offset)),
    }))
    .filter((s) => s.end_s > s.start_s);
  const withFallback = withPlayerFallback(upload, shifted);
  // Idempotent window: clear anything this window produced before.
  await db.remove(
    "segments",
    `job_id=eq.${job.id}&start_s=gte.${offset}&start_s=lt.${offset + len}`
  );
  for (const s of withFallback) {
    await db.insert("segments", {
      ...s,
      job_id: job.id,
      upload_id: job.upload_id,
      user_id: job.user_id,
      verified: true, // this IS the verify stage: its makes are final
    });
  }
  // NOTE: the chunk + zoom objects are NOT deleted here. Cleanup
  // happens in stepJudging AFTER the batch's judged state persists
  // (see below): deleting inside the unit let a platform-killed
  // invocation erase files the persisted state still pointed at,
  // and the next invocation then churned through the missing-object
  // recovery (re-render / re-splice) instead of progressing.
  return withFallback.length;
}

// Render standalone clips for segments judged as makes but not yet
// rendered — the incremental-results path: a highlight becomes
// playable minutes into processing instead of only at the end.
// Bounded per pass and budget-gated; the rendering stage remains
// the backstop that renders everything still missing. Failures are
// recorded, never fatal (the backstop retries).
async function renderPendingClips(ctx, maxCount) {
  const { job } = ctx;
  const p = job.progress;
  const pending = await db.list(
    "segments",
    `select=*&job_id=eq.${job.id}&clip_path=is.null&order=start_s.asc&limit=${maxCount}`
  );
  for (const seg of pending) {
    if (Date.now() > ctx.deadline - 8000) break;
    try {
      await renderSegmentClip(ctx, seg);
    } catch (e) {
      p.lastClipRenderError = String(e?.message || e).slice(0, 300);
    }
    await persist(ctx);
  }
}

// ---------------- partial game reel ----------------
// A user must have a real, watchable highlight reel within the
// first minutes of judging — not only when the last window is
// judged (the Dec 4, 2026 Nashua test: makes existed at minute ~5
// and still no reel at minute 35, because the game reel rendered
// only in the final stage). After every PARTIAL_REEL_EVERY new
// rendered makes — and once more when judging completes — the
// game reel is (re)rendered from the makes SO FAR and stored on
// the game reel row (the same rendered_path the final render
// overwrites), with the marker in progress.partialReel so the
// reel page and My Reels can label it honestly: highlights so
// far, still processing. Failures are recorded, never fatal.
async function maybeRenderPartialReel(ctx, { force = false } = {}) {
  const { job } = ctx;
  const p = job.progress;
  if (ctx.deadline - Date.now() < PARTIAL_REEL_MIN_BUDGET_MS) return;
  const already = p.partialReel?.makes || 0;
  const segs = (
    await db.list("segments", `select=*&job_id=eq.${job.id}&order=start_s.asc`)
  )
    .filter((s) => s.clip_path)
    .slice()
    .sort((a, b) => Number(a.start_s) - Number(b.start_s));
  if (!segs.length) return;
  if (force ? segs.length <= already : segs.length - already < PARTIAL_REEL_EVERY) return;
  const reels = await db.list("reels", `select=*&job_id=eq.${job.id}`);
  const game = reels.find((r) => (r.kind || "game") !== "player");
  if (!game) return;
  try {
    await renderReel(ctx, game, segs);
    p.partialReel = { makes: segs.length, at: nowIso() };
  } catch (e) {
    p.lastPartialReelError = String(e?.message || e).slice(0, 300);
  }
  await persist(ctx).catch(() => {});
}

// ---------------- triage (stage 1 of judging) ----------------
// Screen ONE spliced window with the fast model on the RAW clip
// (no zoom render — see engine.js). A "no" settles the window; a
// "yes" sends it to the verify queue with the model's tentative
// scorer attribution (the verify stage makes the final call).
async function triageWindow(ctx, offset) {
  const { job } = ctx;
  const p = job.progress;
  const duration = p.durationS;
  const len = Math.min(WINDOW_LEN, duration - offset);
  const chunkUrl = await createSignedDownload(p.spliced[offset], 3600);
  return triageWindowFromVideo({
    videoUrl: chunkUrl,
    prompt: job.prompt,
    duration: len,
  });
}

// One judging pass over the windows spliced SO FAR. Runs both as
// the judging stage proper and, for stage overlap, from inside the
// splicing step — judging starts on early windows while later ones
// still splice. Returns true when every currently-spliced window is
// judged or exhausted; false when budget ran out with work left.
// Sets ctx.resplice when a window's chunk was flagged missing
// from storage (progress.chunkMissing) for re-verification.
//
// TWO STAGES (Dec 7, 2026 finish build): a window flows
// triage → (candidate only) zoom render → strict verify. Triage
// "no" settles the window as judged with no segment; only verified
// makes become segments. Windows judged under the pre-triage
// single-stage design carry judged=true already and never re-enter.
async function judgePass(ctx) {
  const { job } = ctx;
  const p = job.progress;
  p.zoomReady = p.zoomReady || {};
  // Jobs whose progress was written before a bucket existed (e.g. a
  // job mid-flight across a deploy) must not crash on the missing
  // key: initialize every bucket at stage entry. (Dec 4, 2026: the
  // unguarded renderFailures read in exhausted() below killed every
  // job that reached judging — "Cannot read properties of undefined
  // (reading '0')".)
  p.judgeFailures = p.judgeFailures || {};
  p.renderFailures = p.renderFailures || {};
  p.triaged = p.triaged || {};
  p.triageFailures = p.triageFailures || {};
  p.triageStats = p.triageStats || { triaged: 0, candidates: 0 };
  p.chunkMissing = p.chunkMissing || {}; // offset -> true when a judging call found the spliced chunk missing from storage; the spliced entry itself is NEVER deleted (monotonic counts, Dec 7, 2026 final fix pass) — the splice stage re-verifies flagged windows instead
  if (!p.triageBatch) p.triageBatch = TRIAGE_BATCH_START;
  applyScopeCap(ctx); // settle beyond-cap windows on jobs planned before the cap existed
  // Entry housekeeping on a FRESH slice budget: turn judged makes
  // into clips and refresh the partial reel BEFORE the pass spends
  // its budget on batches. End-of-pass calls to these same steps
  // are budget-gated and starved whenever a judge batch runs long
  // (the common case) — the Dec 4, 2026 smoke watched rendered
  // makes sit uncompiled for advance after advance. Both steps
  // self-gate; below threshold this costs one segments query.
  await renderPendingClips(ctx, CLIP_RENDER_PER_PASS);
  await maybeRenderPartialReel(ctx);
  // In-scope spliced windows only: beyond-cap windows (settled in
  // cappedOut) are never judged, and segments a job already earned
  // beyond the cap under an earlier build are untouched — finalizing
  // still renders reels from ALL verified segments the job has.
  const splicedKeys = Object.keys(p.spliced).map(Number).sort((a, b) => a - b);
  const capS = Number(p.capSeconds) || ctx.capS || CAP_S; // the cap this job was planned with governs its judging scope
  const offsets =
    Number(p.durationS) > capS ? splicedKeys.filter((o) => o < capS) : splicedKeys;
  // A window leaves the queue when its VERIFY calls exhaust
  // (judgeFailures), its zoom RENDERS exhaust (renderFailures), or
  // its TRIAGE calls exhaust (triageFailures) — separate buckets:
  // an infrastructure problem is not a judging verdict.
  const exhausted = (o) =>
    (p.judgeFailures[o] || 0) >= MAX_ITEM_FAILURES ||
    (p.renderFailures[o] || 0) >= MAX_ITEM_FAILURES ||
    (p.triageFailures[o] || 0) >= MAX_ITEM_FAILURES;
  // Windows the provider told us to back off from (402 in-flight
  // budget / 429) during THIS pass, at either stage: they are not
  // failures and must not burn their retry budget — they retry on
  // a later advance, once in-flight requests settle.
  const cooldown = new Set();
  // Windows whose stored files turned out missing during THIS
  // pass (chunk deleted by an earlier build, phantom zoom): they
  // are flagged for re-verification / re-render and must not be
  // retried again in the same pass. Ascending queue order made two such
  // windows (offsets 30 and 90 on the Nashua job) the head of the
  // queue — their recovery cycle consumed whole advances while
  // 300+ healthy windows waited (Dec 4, 2026, fix build #2). One
  // recovery event per window per pass; the rest of the queue
  // keeps moving.
  const recovering = new Set();
  let verifyBatchesFired = 0;
  let triageBatchesFired = 0;

  // ---- one VERIFY batch (strict model, candidates with zooms) ----
  // Model calls run concurrently, but each window's outcome is
  // recorded and PERSISTED as it settles (persists are chained to
  // serialize writes of the shared progress object). The old
  // all-or-nothing batch persist lost every settled window whenever
  // one call hung toward its timeout and the platform killed the
  // invocation first — judging made no durable progress for hours
  // (Dec 4, 2026). Returns true when anything progressed.
  async function runVerifyBatch(batch) {
    let progressed = false;
    const cleanup = [];
    let persistChain = Promise.resolve();
    const recordAndPersist = (offset, result) => {
      persistChain = persistChain.then(async () => {
        if (result.status === "fulfilled") {
          p.judged[offset] = true;
          cleanup.push(p.spliced[offset], p.zoomReady[offset]);
          delete p.zoomReady[offset];
          p.makes += result.value;
          progressed = true;
        } else {
          const msg = String(result.reason?.message || result.reason);
          if (/Object not found|NoSuchKey|not_found/.test(msg)) {
            // Stored zoom vanished: re-render it on a later pass.
            // Park the window for THIS pass — recovery must never
            // head-of-line block the healthy queue behind it.
            delete p.zoomReady[offset];
            recovering.add(offset);
            p.lastJudgeError = `zoom missing from storage; re-rendering window ${offset} [raw: ${msg.slice(0, 160)}]`;
            progressed = true;
          } else if (/OpenRouter (402|429)/.test(msg)) {
            // Provider-side concurrency/budget backpressure
            // (in_flight_budget_exhausted): NOT a verdict on the
            // window. Don't count it toward judgeFailures — park
            // the window for the rest of this pass and let a later
            // advance retry it when in-flight calls have settled.
            cooldown.add(offset);
            p.lastJudgeError = `provider backpressure; window ${offset} deferred [raw: ${msg.slice(0, 160)}]`;
            progressed = true;
          } else {
            p.judgeFailures[offset] = (p.judgeFailures[offset] || 0) + 1;
            p.lastJudgeError = msg.slice(0, 300);
            if (exhausted(offset)) {
              delete p.zoomReady[offset];
              removeObjects([p.spliced[offset]]).catch(() => {});
              progressed = true; // judged-empty by exhaustion
            }
          }
        }
        sampleRate(ctx);
        await persist(ctx);
      });
      return persistChain;
    };
    await Promise.allSettled(
      batch.map((o) =>
        judgeZoomedWindow(ctx, o).then(
          (value) => recordAndPersist(o, { status: "fulfilled", value }),
          (reason) => recordAndPersist(o, { status: "rejected", reason })
        )
      )
    );
    await persistChain;
    // Judged state is durable now — safe to remove the batch's
    // chunk + zoom objects. Fire-and-forget: if this invocation
    // dies first, the worst case is orphaned files, never state
    // pointing at files that are gone.
    if (cleanup.length) removeObjects(cleanup.filter(Boolean)).catch(() => {});
    return progressed;
  }

  // ---- one TRIAGE batch (fast model, raw clips) ----
  // Same per-settle chained persist as verify. A "no" verdict
  // settles the window as judged (chunk deleted once the settle is
  // durable); a "yes" records the tentative attribution and keeps
  // the chunk for the zoom render. 402/429 parks the window for
  // the pass AND halves the persisted batch width — the width is
  // the funnel's throttle against OpenRouter's in-flight budget,
  // and it only grows back (+1, capped) on fully clean batches.
  async function runTriageBatch(batch, batchSize) {
    let progressed = false;
    let sawBackpressure = false;
    const cleanup = [];
    let persistChain = Promise.resolve();
    const recordAndPersist = (offset, result) => {
      persistChain = persistChain.then(async () => {
        if (result.status === "fulfilled") {
          const v = result.value;
          p.triageStats.triaged += 1;
          if (v.candidate) {
            p.triaged[offset] = { team: v.player_team, number: v.player_number };
            p.triageStats.candidates += 1;
          } else {
            p.judged[offset] = true; // settled: no score in this window
            cleanup.push(p.spliced[offset]);
            if (p.zoomReady[offset]) {
              // A zoom rendered by an earlier build for a window
              // triage now rejects: it is dead weight, remove it.
              cleanup.push(p.zoomReady[offset]);
              delete p.zoomReady[offset];
            }
          }
          progressed = true;
        } else {
          const msg = String(result.reason?.message || result.reason);
          if (/Object not found|NoSuchKey|not_found/.test(msg)) {
            // The spliced clip appears gone from storage: flag it
            // for re-verification and let the caller re-splice if
            // it is truly missing; park the window for the rest of
            // this pass. The spliced entry is NOT deleted — the
            // displayed spliced count must never go backwards
            // (Bruce watched it flicker 60 → 59, Dec 7, 2026); the
            // splice stage sign-checks flagged windows and only
            // re-cuts ones storage actually disowns.
            p.chunkMissing[offset] = true;
            recovering.add(offset);
            p.lastTriageError = `chunk missing from storage; re-splicing window ${offset} [raw: ${msg.slice(0, 160)}]`;
            ctx.resplice = true;
            progressed = true;
          } else if (/OpenRouter (402|429)/.test(msg)) {
            cooldown.add(offset);
            sawBackpressure = true;
            p.lastTriageError = `provider backpressure at triage; window ${offset} deferred [raw: ${msg.slice(0, 160)}]`;
            progressed = true;
          } else {
            p.triageFailures[offset] = (p.triageFailures[offset] || 0) + 1;
            p.lastTriageError = msg.slice(0, 300);
            if (exhausted(offset)) {
              removeObjects([p.spliced[offset]]).catch(() => {});
              progressed = true; // settled-empty by exhaustion
            }
          }
        }
        sampleRate(ctx);
        await persist(ctx);
      });
      return persistChain;
    };
    await Promise.allSettled(
      batch.map((o) =>
        triageWindow(ctx, o).then(
          (value) => recordAndPersist(o, { status: "fulfilled", value }),
          (reason) => recordAndPersist(o, { status: "rejected", reason })
        )
      )
    );
    await persistChain;
    if (cleanup.length) removeObjects(cleanup.filter(Boolean)).catch(() => {});
    // Adapt the width for the NEXT batch (persisted in progress, so
    // the adaptation survives across advances, not just this pass).
    const next = sawBackpressure
      ? Math.max(TRIAGE_BATCH_MIN, Math.floor(batchSize / 2))
      : batch.length >= batchSize
        ? Math.min(TRIAGE_BATCH_MAX, batchSize + 1)
        : batchSize;
    if (next !== p.triageBatch) {
      p.triageBatch = next;
      await persist(ctx);
    }
    return progressed;
  }

  // ---- one ZOOM RENDER batch (candidates only) ----
  // Renders in parallel (CPU-bound encodes, bounded concurrency),
  // each persisted as it settles via the same chained-persist
  // pattern — a platform kill loses only the renders in flight.
  async function runRenderBatch(batch) {
    let progressed = false;
    let persistChain = Promise.resolve();
    const recordRender = (offset, result) => {
      persistChain = persistChain.then(async () => {
        if (result.status === "fulfilled") {
          p.zoomReady[offset] = result.value;
          progressed = true;
        } else {
          const msg = String(result.reason?.message || result.reason);
          if (/Object not found|NoSuchKey|not_found/.test(msg)) {
            // The spliced clip appears gone from storage (e.g.
            // removed by an earlier cleanup): don't burn retries
            // on it — flag it for re-verification and let the
            // caller re-splice if it is truly missing. State must
            // never trust its own inventory over the storage truth,
            // but the spliced entry is NOT deleted: the displayed
            // spliced count must never go backwards (Dec 7, 2026
            // final fix pass) — the splice stage sign-checks
            // flagged windows and only re-cuts ones storage
            // actually disowns. The window is ALSO parked for the
            // rest of this pass (recovering): the pass continues
            // with healthy windows instead of ending on this one —
            // the caller re-splices it afterwards via ctx.resplice.
            p.chunkMissing[offset] = true;
            recovering.add(offset);
            p.lastRenderError = `chunk missing from storage; re-splicing window ${offset} [raw: ${msg.slice(0, 160)}]`;
            ctx.resplice = true;
            progressed = true;
          } else {
            p.renderFailures[offset] = (p.renderFailures[offset] || 0) + 1;
            p.lastRenderError = `zoom render: ${msg.slice(0, 280)}`;
            if (exhausted(offset)) removeObjects([p.spliced[offset]]).catch(() => {});
          }
        }
        await persist(ctx);
      });
      return persistChain;
    };
    await Promise.allSettled(
      batch.map((o) =>
        renderZoomForWindow(ctx, o).then(
          (value) => recordRender(o, { status: "fulfilled", value }),
          (reason) => recordRender(o, { status: "rejected", reason })
        )
      )
    );
    await persistChain;
    // No early return on ctx.resplice: the dropped window is in
    // `recovering` and out of the queue; the pass continues with
    // the healthy windows and the caller re-splices afterwards.
    return progressed;
  }

  while (true) {
    const remaining = offsets.filter((o) => !p.judged[o] && !exhausted(o) && !recovering.has(o));
    if (!remaining.length) return recovering.size === 0; // windows in recovery still owe a re-splice/re-render — not done
    const live = remaining.filter((o) => !cooldown.has(o));
    if (!live.length) return false; // everything left is cooling down; a later advance retries
    if (ctx.deadline - Date.now() < 12000) return false; // don't start a unit the platform would kill mid-flight
    const ready = live.filter((o) => p.triaged[o] && p.zoomReady[o]); // verify-ready candidates
    const unrenderedCand = live.filter((o) => p.triaged[o] && !p.zoomReady[o]); // candidates awaiting zooms
    const triageQ = live.filter((o) => !p.triaged[o]); // never triaged
    // Candidates triage has found that verification has not yet
    // settled — the verify backlog. When it is material, gate 1's
    // early-drain path starts verification in partial batches
    // instead of waiting for a full JUDGE_BATCH of zoom-ready
    // candidates to coexist with the first-batch budget gate —
    // inside a 2-minute worker slice that combination arrived so
    // late that verification trailed a whole triage wave, and the
    // processing view sat at "0 highlights" for plays the fast
    // pass had already found (Dec 7, 2026, Olympic test).
    const verifyBacklog = Math.max(
      0,
      (p.triageStats.candidates || 0) - ((p.verifyStats && p.verifyStats.windows) || 0)
    );
    const earlyDrain = ready.length >= VERIFY_EARLY_DRAIN_MIN && verifyBacklog >= VERIFY_EARLY_DRAIN_MIN;
    const budgetLeft = ctx.deadline - Date.now();
    // Budget gates are tiered: the FIRST verify batch of a pass
    // keeps the full 40s gate (the Dec 4, 2026 stall — a final
    // batch fired with ~10s left and killed pre-settle — was an
    // all-or-nothing-persist failure, already fixed); later batches
    // fire on a shorter budget because every settle persists
    // independently. Triage calls are ~3–4x faster than verify
    // calls, so their gates are proportionally shorter.
    const judgeBudget = verifyBatchesFired === 0 ? JUDGE_BATCH_MIN_BUDGET_MS : JUDGE_BATCH_NEXT_MIN_BUDGET_MS;

    // 1) VERIFY — a full batch of ready candidates, a partial
    // batch when nothing upstream can still produce candidates,
    // or an early-drain partial batch once the verify backlog is
    // material (fired on the shorter next-batch budget gate:
    // per-settle persists make a late batch safe, as in gate 5).
    if (
      ready.length &&
      (ready.length >= JUDGE_BATCH || earlyDrain || (!unrenderedCand.length && !triageQ.length)) &&
      budgetLeft >= (earlyDrain && ready.length < JUDGE_BATCH ? JUDGE_BATCH_NEXT_MIN_BUDGET_MS : judgeBudget)
    ) {
      const progressed = await runVerifyBatch(ready.slice(0, JUDGE_BATCH));
      verifyBatchesFired++;
      if (!progressed) return false;
      // Incremental results: turn fresh makes into playable clips
      // now, not at the end of the job.
      if (ctx.deadline - Date.now() >= CLIP_RENDER_MIN_BUDGET_MS) {
        await renderPendingClips(ctx, CLIP_RENDER_PER_PASS);
      }
      // ...and once enough of them exist, a watchable partial
      // game reel (self-gated on budget and the new-makes count).
      await maybeRenderPartialReel(ctx);
      continue;
    }
    // 2) ZOOM RENDERS — once one render batch of candidates is
    // waiting, render their zooms before triaging more, so
    // verify-ready candidates start accumulating at the front of
    // the pass instead of only in its budget tail and the verify
    // stage never starves behind the funnel.
    if (unrenderedCand.length >= ZOOM_PARALLEL && budgetLeft >= ZOOM_MIN_BUDGET_MS) {
      const progressed = await runRenderBatch(unrenderedCand.slice(0, ZOOM_PARALLEL));
      if (!progressed) return false;
      continue;
    }
    // 3) TRIAGE — the fast screen. Every window passes through
    // here exactly once; it is the throughput stage.
    const triageBudget = triageBatchesFired === 0 ? TRIAGE_BATCH_MIN_BUDGET_MS : TRIAGE_BATCH_NEXT_MIN_BUDGET_MS;
    if (triageQ.length && budgetLeft >= triageBudget) {
      const size = Math.max(TRIAGE_BATCH_MIN, Math.min(TRIAGE_BATCH_MAX, p.triageBatch || TRIAGE_BATCH_START));
      const progressed = await runTriageBatch(triageQ.slice(0, size), size);
      triageBatchesFired++;
      if (!progressed) return false;
      continue;
    }
    // 4) ZOOM RENDERS — the remaining candidates (fewer than a
    // full verify batch, or triage budget ran short this pass).
    if (unrenderedCand.length && budgetLeft >= ZOOM_MIN_BUDGET_MS) {
      const progressed = await runRenderBatch(unrenderedCand.slice(0, ZOOM_PARALLEL));
      if (!progressed) return false;
      continue;
    }
    // 5) VERIFY — a partial batch on the shorter gate when the
    // fuller gates above could not fire but ready candidates and
    // enough slice for one call remain.
    if (ready.length && budgetLeft >= JUDGE_BATCH_NEXT_MIN_BUDGET_MS) {
      const progressed = await runVerifyBatch(ready.slice(0, JUDGE_BATCH));
      verifyBatchesFired++;
      if (!progressed) return false;
      if (ctx.deadline - Date.now() >= CLIP_RENDER_MIN_BUDGET_MS) {
        await renderPendingClips(ctx, CLIP_RENDER_PER_PASS);
      }
      await maybeRenderPartialReel(ctx);
      continue;
    }
    return false;
  }
}

async function stepJudging(ctx) {
  const { job } = ctx;
  const done = await judgePass(ctx);
  if (ctx.resplice) {
    // A chunk vanished mid-judging: go back and re-splice it; the
    // advance loop re-enters splicing within this same call when
    // budget remains.
    ctx.resplice = false;
    job.stage = "splicing";
    ctx.transitioned = true;
    await persist(ctx);
    return;
  }
  if (!done) return; // budget spent; the next advance continues
  // Judging is complete: refresh the partial game reel one last
  // time so the complete set of makes is watchable as a reel
  // during finalizing/rendering, not only at the very end.
  await maybeRenderPartialReel(ctx, { force: true });
  job.stage = "finalizing";
  ctx.transitioned = true;
  await persist(ctx);
}

// ---------------- finalizing: dedupe → reels → poster ----------------
async function stepFinalizing(ctx) {
  const { job, upload } = ctx;
  const segs = (
    await db.list("segments", `select=*&job_id=eq.${job.id}&order=start_s.asc`)
  ).slice().sort((a, b) => Number(a.start_s) - Number(b.start_s));
  // Overlapping windows can both report the same play: within ~3s,
  // keep the tighter bracket (the reference pipeline's dedupe rule).
  const kept = [];
  for (const s of segs) {
    const prev = kept[kept.length - 1];
    if (prev && Number(s.start_s) - Number(prev.start_s) <= 3) {
      const dNew = Number(s.end_s) - Number(s.start_s);
      const dPrev = Number(prev.end_s) - Number(prev.start_s);
      if (dNew < dPrev) {
        await db.remove("segments", `id=eq.${prev.id}`);
        kept[kept.length - 1] = s;
      } else {
        await db.remove("segments", `id=eq.${s.id}`);
      }
    } else {
      kept.push(s);
    }
  }
  job.progress.makes = kept.length;
  await finalizeReels(job.user_id, job, upload, kept);
  // Poster: first moment (or mid-game), scaled small — it is stored
  // as a data URL and rides in reel payloads, so size matters. Game
  // reel only; player reels reuse the game's poster slot by design of
  // the payload (they render their own first frame client-side).
  try {
    const posterT = kept.length ? Number(kept[0].start_s) + 1 : Math.floor(Number(upload.duration_s) / 2);
    const pf = TMP(`${job.id}-poster.jpg`);
    await ff.extractPoster(ctx.masterUrl, posterT, pf);
    const poster = `data:image/jpeg;base64,${readFileSync(pf).toString("base64")}`;
    try { unlinkSync(pf); } catch {}
    const reels = await db.list("reels", `select=id,kind&job_id=eq.${job.id}`);
    const game = reels.find((r) => (r.kind || "game") !== "player");
    if (game) {
      await db.update("reels", `id=eq.${game.id}`, { poster_url: poster, updated_at: nowIso() });
    }
  } catch {
    // poster is cosmetic; never fail the job over it
  }
  job.stage = "rendering";
  ctx.transitioned = true;
  await persist(ctx);
}

// ---------------- rendering ----------------
async function renderSegmentClip(ctx, seg) {
  const { job } = ctx;
  const tmp = TMP(`${job.id}-clip-${seg.id}.mp4`);
  const path = `${job.user_id}/pipeline/${job.id}/render-clip-${seg.id}.mp4`;
  try {
    // Inside the pipeline the encode is bounded by the advance
    // slice (the rendering STAGE re-renders anything still missing
    // with the full budget): an incremental clip that cannot finish
    // inside the slice fails and retries, rather than taking the
    // invocation — and its pending persists — down with it.
    const timeoutMs = Math.max(15000, Math.min(240000, ctx.deadline - Date.now() - 5000));
    await ff.renderClip(ctx.masterUrl, Number(seg.start_s), Number(seg.end_s) - Number(seg.start_s), tmp, {
      timeoutMs,
    });
    await uploadVerified(path, readFileSync(tmp), "video/mp4");
    await db.update("segments", `id=eq.${seg.id}`, { clip_path: path });
    seg.clip_path = path;
  } finally {
    try { unlinkSync(tmp); } catch {}
  }
}

async function renderReel(ctx, reel, segs) {
  const { job } = ctx;
  const tmp = TMP(`${job.id}-reel-${reel.id}.mp4`);
  const path = `${job.user_id}/pipeline/${job.id}/render-reel-${reel.id}.mp4`;
  try {
    const urls = [];
    for (const s of segs) urls.push(await createSignedDownload(s.clip_path, 3600));
    await ff.concatRemote(urls, tmp, { timeoutMs: 240000 });
    await uploadVerified(path, readFileSync(tmp), "video/mp4");
    await db.update("reels", `id=eq.${reel.id}`, { rendered_path: path, updated_at: nowIso() });
    reel.rendered_path = path;
  } finally {
    try { unlinkSync(tmp); } catch {}
  }
}

async function stepRendering(ctx) {
  const { job } = ctx;
  const segs = (
    await db.list("segments", `select=*&job_id=eq.${job.id}&order=start_s.asc`)
  ).slice().sort((a, b) => Number(a.start_s) - Number(b.start_s));
  // Moment clips, one at a time (encoding is the CPU-bound unit; the
  // deadline check between clips keeps each advance bounded).
  for (const s of segs) {
    if (s.clip_path) continue;
    if (Date.now() > ctx.deadline) return;
    await renderSegmentClip(ctx, s);
    await persist(ctx);
  }
  // Compiled reels: game first, then one per player.
  const reels = await db.list("reels", `select=*&job_id=eq.${job.id}&order=created_at.asc`);
  const gameReel = reels.find((r) => (r.kind || "game") !== "player");
  const ordered = [
    ...(gameReel ? [gameReel] : []),
    ...reels.filter((r) => r.kind === "player"),
  ];
  for (const reel of ordered) {
    // A game reel whose rendered_path holds a PARTIAL (so-far)
    // compilation must be re-rendered from the final segment set —
    // the marker, not the path, says whether the render is final.
    const isPartialGame = reel === gameReel && Boolean(job.progress.partialReel);
    if (reel.rendered_path && !isPartialGame) continue;
    const mine =
      reel.kind === "player"
        ? segs.filter((s) => playerKeyOf(s) === reelPlayerKey(reel, segs))
        : segs;
    if (!mine.length) continue;
    if (Date.now() > ctx.deadline) return;
    await renderReel(ctx, reel, mine);
    if (isPartialGame) job.progress.partialReel = null; // the render is complete now; clear the so-far marker
    await persist(ctx);
  }
  // Done. Sample-designated jobs also publish their reels (the
  // landing page serves exactly one designated sample game).
  if (job.progress.publishSample) {
    const fresh = await db.list("reels", `select=*&job_id=eq.${job.id}`);
    for (const r of fresh) {
      if (!r.published) {
        await db.update("reels", `id=eq.${r.id}`, {
          published: true,
          slug: slugify(r.title, r.id),
          updated_at: nowIso(),
        });
      }
    }
  }
  job.status = "done";
  job.stage = "done";
  ctx.transitioned = true;
  await persist(ctx, { engine: `${videoEngineName()}+triage:${triageModelName()}+judge:${judgeModelName()}`, error: null });
}

// ---------------- the advance driver ----------------
const STAGE_STEPS = {
  chunking: stepChunking,
  preparing: stepSplicing, // the adoption sweep runs under this label (see adoptionSweep); the step hands the stage back to splicing when the sweep is done
  splicing: stepSplicing,
  judging: stepJudging,
  finalizing: stepFinalizing,
  rendering: stepRendering,
};

const MAX_ADVANCE_FAILURES = 5; // consecutive advance-level failures before a job is marked failed

// WORKER DELTA 2: the claim lapse is 15 minutes by default
// (WORKER_CLAIM_MS) instead of production's 75s. A worker run holds
// a job for many minutes; every persist still rotates and extends
// the claim, so the lapse only governs how soon a DEAD worker's job
// becomes claimable again (the next scheduler tick). The longest
// persist gap in a live run is one unit of work (a reel concat,
// ~4 min worst case), so 15 min is margin, not pacing. The floor
// keeps an operator from setting it under the longest unit.
const CLAIM_MS = Math.max(300000, parseInt(process.env.WORKER_CLAIM_MS || "900000", 10) || 900000);

export async function advanceJob(jobId, { deadlineMs = 46000 } = {}) {
  let job = await db.one("jobs", `select=*&id=eq.${jobId}`);
  if (!job) return null;
  if (job.status === "done" || job.status === "failed") return snapshot(job);
  // Claim the job with a REAL claim: a jobs.claim_expires_at
  // timestamp the claimant keeps extending on every persist. The
  // PATCH only matches when no live claim exists (null or expired),
  // so two drivers (frontend poll + chain) can never work the same
  // job at once. The previous updated_at compare-and-swap did NOT
  // guarantee this: a second claimant reading the row AFTER the
  // first claim's write matched the CAS and worked in parallel —
  // and the two workers then deleted each other's working files
  // (the recurring "zoom/chunk missing from storage" churn,
  // root-caused Dec 4, 2026). A claimant that dies leaves a claim
  // that lapses within CLAIM_MS, so jobs self-heal.
  const nowMs = Date.now();
  const claimValue = new Date(nowMs + CLAIM_MS).toISOString();
  const claimed = await db.update(
    "jobs",
    `id=eq.${jobId}&or=(claim_expires_at.is.null,claim_expires_at.lt.${new Date(nowMs).toISOString()})`,
    {
      status: "processing",
      claim_expires_at: claimValue,
      updated_at: nowIso(),
    }
  );
  if (!claimed) {
    const fresh = await db.one("jobs", `select=*&id=eq.${jobId}`);
    return snapshot(fresh || job);
  }
  job = claimed;
  job.progress = job.progress || {};
  const upload = await db.one("uploads", `select=*&id=eq.${job.upload_id}`);
  // Tier scope (PRD, restored Dec 7, 2026): the analysis cap comes
  // from the upload owner's profile — Free 1800s, Premium 10800s.
  const profile = await db
    .one("profiles", `select=*&user_id=eq.${job.user_id}`)
    .catch(() => null);
  const capS = capForOwner(Boolean(profile?.is_premium));
  const ctx = {
    job,
    upload,
    capS,
    deadline: Date.now() + deadlineMs,
    transitioned: false,
    masterUrl: null,
    // The fence token for every write this worker makes (see
    // persist): the exact claim value it acquired; persist rotates
    // it on each write.
    claimValue,
  };
  if (!upload) {
    await failJob(ctx, new Error("upload not found"));
    return snapshot(ctx.job);
  }
  try {
    ctx.masterUrl = await createSignedDownload(upload.storage_path, 3600);
    let guard = 0;
    while (guard++ < 10) {
      const step = STAGE_STEPS[job.stage || "chunking"];
      if (!step) break;
      ctx.transitioned = false;
      await step(ctx);
      if (job.status === "done" || job.status === "failed") break;
      if (!ctx.transitioned) break; // stage still has unit work; next advance continues it
      if (Date.now() > ctx.deadline - 5000) break;
    }
  } catch (e) {
    if (e?.claimLost) {
      // Another worker owns the job now; stand down quietly. This
      // is the fencing working, not a failure — never count it
      // toward advanceFailures and never fail the job over it.
      const fresh = await db.one("jobs", `select=*&id=eq.${jobId}`).catch(() => null);
      return snapshot(fresh || job);
    }
    // A step-level exception is usually TRANSIENT infrastructure
    // noise (an undici "fetch failed" to Supabase/OpenRouter), not a
    // verdict on the job: Dec 4, 2026, a single such blip killed a
    // job outright. Tolerate up to MAX_ADVANCE_FAILURES consecutive
    // failures — recorded in progress — before marking failed; any
    // successful advance resets the count below.
    job.progress.advanceFailures = (job.progress.advanceFailures || 0) + 1;
    // Message AND the top stack frames: a bare message ("Cannot read
    // properties of undefined (reading '0')") cost a full diagnostic
    // cycle on Dec 4, 2026 — the stack names the exact line.
    job.progress.lastAdvanceError = `${String(e?.message || e)} || ${(e?.stack || "").split("\n").slice(1, 4).join(" <- ").trim()}`.slice(0, 500);
    console.error("advanceJob step failure:", e?.stack || e);
    if (job.progress.advanceFailures >= MAX_ADVANCE_FAILURES) {
      await failJob(ctx, e);
    } else {
      job.status = "processing";
      try {
        await persist(ctx);
      } catch {
        // Even the tolerance write failed; the job stays
        // queued/processing in the DB and a later advance retries.
      }
    }
    return snapshot(ctx.job);
  }
  if (job.progress.advanceFailures) {
    job.progress.advanceFailures = 0;
    try {
      await persist(ctx);
    } catch {
      // best effort reset
    }
  }
  // Release the claim so the next poll / chain tick can continue
  // the job immediately — the claim serializes CONCURRENT workers;
  // it must not pace sequential ones. The release is FENCED on this
  // worker's claim value: the previous unconditional release could
  // null a SUCCESSOR'S live claim (after this worker's own claim
  // had lapsed mid-advance), admitting a third concurrent worker —
  // half the churn traced on Dec 4, 2026. If the fence matches
  // nothing, the claim is no longer ours to release; it lapses or
  // was already taken over.
  if (ctx.job.status !== "done" && ctx.job.status !== "failed" && ctx.claimValue) {
    try {
      const released = await db.update(
        "jobs",
        `id=eq.${job.id}&claim_expires_at=eq.${ctx.claimValue}`,
        {
          claim_expires_at: null,
          updated_at: nowIso(),
        }
      );
      if (released) ctx.job = released;
    } catch {
      // claim lapses on its own
    }
  }
  return snapshot(ctx.job);
}

// Highlights found SO FAR for a job — the incremental-results feed
// the upload page renders live under its progress bar. One entry per
// segment judged a make, with a signed playable URL once its
// standalone clip has rendered (incrementally during judging, or in
// the rendering stage). Pre-finalize the list can still shrink:
// finalizing dedupes overlapping windows' double-reports.
const fmtClock = (s) => {
  const t = Math.max(0, Math.floor(Number(s) || 0));
  return `${Math.floor(t / 60)}:${String(t % 60).padStart(2, "0")}`;
};

export async function getHighlights(jobId) {
  const segs = await db.list("segments", `select=*&job_id=eq.${jobId}&order=start_s.asc`);
  return Promise.all(
    segs.map(async (s) => ({
      id: s.id,
      start_s: Number(s.start_s),
      end_s: Number(s.end_s),
      timeLabel: fmtClock(s.start_s),
      player_team: s.player_team ?? null,
      player_number: s.player_number ?? null,
      player_label: s.player_label ?? null,
      label: s.label,
      clipUrl: s.clip_path
        ? await createSignedDownload(s.clip_path, 3600).catch(() => null)
        : null,
      rendered: Boolean(s.clip_path),
    }))
  );
}

// Advance every active job a slice (chain/cron driver). When work
// remains and a public base URL is known, chain one more invocation
// so jobs keep moving without any external driver.
export async function advanceAllActive({ deadlineMs = 46000, baseUrl = null, chainDepth = 0 } = {}) {
  const jobs = await db.list(
    "jobs",
    "select=*&status=in.(queued,processing)&order=updated_at.asc&limit=10"
  );
  const deadline = Date.now() + deadlineMs;
  const results = [];
  for (const j of jobs) {
    const remaining = deadline - Date.now();
    if (remaining < 10000) break;
    const out = await advanceJob(j.id, { deadlineMs: Math.min(remaining, 46000) });
    if (out) results.push({ jobId: j.id, stage: out.stage, status: out.job.status });
  }
  let chained = false;
  if (baseUrl && chainDepth < 500) {
    const stillActive = await db.list(
      "jobs",
      "select=id&status=in.(queued,processing)&limit=1"
    );
    if (stillActive.length) {
      chained = true;
      const fire = fetch(`${baseUrl}/api/internal/jobs/advance-all`, {
        method: "POST",
        headers: {
          "Content-Type": "application/json",
          Authorization: `Bearer ${process.env.SERVICE_TOKEN || ""}`,
        },
        body: JSON.stringify({ chainDepth: chainDepth + 1 }),
      }).catch(() => {});
      // Give the request a moment to leave this invocation; the
      // chained invocation runs independently to completion.
      await Promise.race([fire, new Promise((r) => setTimeout(r, 1500))]);
    }
  }
  return { advanced: results, chained, chainDepth };
}
