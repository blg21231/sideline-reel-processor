// SidelineReel v1 product service layer. Every function takes the
// verified user id (from the Supabase JWT) and enforces ownership here;
// the tables' RLS policies enforce the same rules for direct PostgREST
// access. Public functions serve only published reels.

import { randomUUID } from "node:crypto";
import { db, createSignedUpload, createSignedDownload } from "./db.js";
import { detectMoments, engineName, detectMomentsFromVideo, videoEngineName, verifyScoreFromVideo, playerDisplayLabel } from "./engine.js";

const MAX_UPLOAD_BYTES = 10 * 1024 * 1024 * 1024; // matches storage global + bucket limit (raised 2026-12-04); UI guards lower

// ---------- Freemium tier model (PRD, Dec 3 2026) ----------
// Free: 1 upload per calendar month, footage < 30 min, game reel only —
// individual player reels are GENERATED but locked (no playback URL) —
// and game-reel sharing is capped at 3 email recipients.
// Premium: unlimited uploads up to 3 hours, player reels unlocked,
// any reel shareable to specified email addresses.
// All enforcement is here, server-side; the frontend only renders state.
export const FREE_MONTHLY_UPLOADS = 1;
export const FREE_MAX_DURATION_S = 30 * 60; // footage must be < 30 min
export const PREMIUM_MAX_DURATION_S = 3 * 60 * 60; // up to 3 hours
export const FREE_MAX_RECIPIENTS = 3;
export const MAX_RECIPIENTS = 50; // sanity cap for premium shares

export function upgradeError(message) {
  const err = new Error(message);
  err.status = 402;
  err.code = "UPGRADE_REQUIRED";
  return err;
}

export async function getProfile(userId) {
  const p = await db.one("profiles", `select=*&user_id=eq.${userId}`);
  return p || { user_id: userId, is_premium: false, stripe_customer_id: null, stripe_subscription_id: null, premium_since: null };
}

export async function isPremium(userId) {
  const p = await getProfile(userId);
  return Boolean(p.is_premium);
}

export async function uploadsThisMonth(userId) {
  const now = new Date();
  const monthStart = new Date(Date.UTC(now.getUTCFullYear(), now.getUTCMonth(), 1)).toISOString();
  const rows = await db.list(
    "uploads",
    `select=id&user_id=eq.${userId}&created_at=gte.${encodeURIComponent(monthStart)}`
  );
  return rows.length;
}

export async function getMe(userId) {
  const profile = await getProfile(userId);
  const used = await uploadsThisMonth(userId);
  const premium = Boolean(profile.is_premium);
  return {
    tier: premium ? "premium" : "free",
    premium,
    premiumSince: profile.premium_since || null,
    usage: { uploadsThisMonth: used },
    limits: premium
      ? { monthlyUploads: null, maxDurationS: PREMIUM_MAX_DURATION_S, maxShareRecipients: MAX_RECIPIENTS, playerReels: true }
      : { monthlyUploads: FREE_MONTHLY_UPLOADS, maxDurationS: FREE_MAX_DURATION_S, maxShareRecipients: FREE_MAX_RECIPIENTS, playerReels: false },
    stripe: { paymentLink: process.env.STRIPE_PAYMENT_LINK_URL || null },
  };
}

export async function setPremium(userId, { premium, customerId, subscriptionId }) {
  const existing = await db.one("profiles", `select=*&user_id=eq.${userId}`);
  const patch = {
    is_premium: Boolean(premium),
    premium_since: premium ? new Date().toISOString() : null,
    updated_at: new Date().toISOString(),
  };
  if (customerId !== undefined) patch.stripe_customer_id = customerId;
  if (subscriptionId !== undefined) patch.stripe_subscription_id = subscriptionId;
  if (existing) return db.update("profiles", `user_id=eq.${userId}`, patch);
  return db.insert("profiles", { user_id: userId, ...patch });
}

// Stripe webhook events -> tier changes. The user is matched by the
// checkout session's client_reference_id, which the frontend sets to
// the Supabase user id when it sends the user to the Payment Link.
export async function applyStripeEvent(event) {
  const type = event?.type;
  const obj = event?.data?.object || {};
  if (type === "checkout.session.completed") {
    const userId = obj.client_reference_id;
    if (!userId) return { handled: false, reason: "no client_reference_id" };
    await setPremium(userId, {
      premium: true,
      customerId: typeof obj.customer === "string" ? obj.customer : undefined,
      subscriptionId: typeof obj.subscription === "string" ? obj.subscription : undefined,
    });
    return { handled: true, userId };
  }
  if (type === "customer.subscription.deleted") {
    const subId = obj.id;
    const rows = subId
      ? await db.list("profiles", `select=*&stripe_subscription_id=eq.${encodeURIComponent(subId)}`)
      : [];
    if (!rows.length) return { handled: false, reason: "subscription not found" };
    await setPremium(rows[0].user_id, { premium: false });
    return { handled: true, userId: rows[0].user_id };
  }
  return { handled: false, reason: "event type not handled" };
}

export async function signUpload(userId, { filename, sizeBytes }) {
  if (sizeBytes && sizeBytes > MAX_UPLOAD_BYTES) {
    const err = new Error(`file too large: limit is ${MAX_UPLOAD_BYTES} bytes`);
    err.status = 413;
    throw err;
  }
  const safe = (filename || "video.mp4").replace(/[^A-Za-z0-9._-]/g, "_");
  const path = `${userId}/${randomUUID()}/${safe}`;
  return createSignedUpload(path);
}

export async function registerUpload(userId, body) {
  // Free-tier enforcement (server-side): duration cap + monthly count.
  const premium = await isPremium(userId);
  const durationS = body.durationS != null ? Number(body.durationS) : null;
  if (durationS != null && Number.isFinite(durationS)) {
    if (!premium && durationS >= FREE_MAX_DURATION_S) {
      throw upgradeError(
        `Free plan covers game footage under 30 minutes — this video is ${Math.round(durationS / 60)} minutes. Upgrade to Premium for games up to 3 hours.`
      );
    }
    if (premium && durationS > PREMIUM_MAX_DURATION_S) {
      const err = new Error("footage is over the 3-hour maximum");
      err.status = 413;
      throw err;
    }
  }
  if (!premium) {
    const used = await uploadsThisMonth(userId);
    if (used >= FREE_MONTHLY_UPLOADS) {
      throw upgradeError(
        "You've used your 1 free upload for this month. Upgrade to Premium for unlimited uploads."
      );
    }
  }
  return db.insert("uploads", {
    user_id: userId,
    title: body.title,
    team_name: body.teamName || null,
    player_name: body.playerName || null,
    jersey_number: body.jerseyNumber || null,
    storage_path: body.storagePath,
    duration_s: body.durationS ?? null,
    size_bytes: body.sizeBytes ?? null,
  });
}

export async function listUploads(userId) {
  return db.list("uploads", `select=*&user_id=eq.${userId}&order=created_at.desc`);
}

async function ownUpload(userId, uploadId) {
  const up = await db.one("uploads", `select=*&id=eq.${uploadId}`);
  if (!up) return null;
  if (up.user_id !== userId) {
    const err = new Error("not your upload");
    err.status = 403;
    throw err;
  }
  return up;
}

export async function playbackForUpload(userId, uploadId) {
  const up = await ownUpload(userId, uploadId);
  if (!up) return null;
  return { url: await createSignedDownload(up.storage_path), upload: up };
}

export async function createJob(userId, { uploadId, presets, prompt }) {
  const up = await ownUpload(userId, uploadId);
  if (!up) return null;
  const job = await db.insert("jobs", {
    user_id: userId,
    upload_id: uploadId,
    presets: presets || [],
    prompt: prompt || null,
    status: "queued",
    // In-app pipeline state (lib/pipeline.js): the job advances in
    // bounded steps from here — chunking → splicing → judging
    // (single AI pass) → finalizing → rendering → done — driven by
    // the frontend's advance polls and the backend's self-chain.
    // No external driver.
    stage: "chunking",
    progress: {},
  });
  const reel = await db.insert("reels", {
    user_id: userId,
    job_id: job.id,
    upload_id: uploadId,
    title: `${up.title} — Highlights`,
    description: prompt || null,
  });
  return { job, reel };
}

export async function listJobs(userId) {
  return db.list("jobs", `select=*&user_id=eq.${userId}&order=created_at.desc`);
}

export async function getJob(userId, jobId) {
  const job = await db.one("jobs", `select=*&id=eq.${jobId}`);
  if (!job) return null;
  if (job.user_id !== userId) {
    const err = new Error("not your job");
    err.status = 403;
    throw err;
  }
  const segments = await db.list("segments", `select=*&job_id=eq.${jobId}&order=start_s.asc`);
  return { job, segments };
}

// After a job's segments are (re)written, rebuild its individual
// player reels: one reel per distinct player_label among the segments.
// The game reel (kind='game', created with the job) always covers all
// segments; player reels filter by player_label in getMyReel. Player
// reels are generated for EVERY user — free users see them locked.
// A reel's DISPLAY title, derived at read time from its fields —
// (game title, kind, team, number) — never a baked string. The
// stored title column is written with this same derivation as a
// fallback for consumers that don't derive, but reads recompute it,
// so a reel's title can never drift from its identity fields.
export function deriveReelTitle(reel, upload) {
  if (!reel) return null;
  if (reel.kind === "player") {
    const label =
      reel.player_team || reel.player_number
        ? playerDisplayLabel(reel.player_team, reel.player_number)
        : reel.player_label || "Player";
    return upload?.title ? `${upload.title} — ${label}` : label;
  }
  return upload?.title ? `${upload.title} — Highlights` : reel.title;
}

export async function finalizeReels(userId, job, upload, segments) {
  await db.remove("reels", `job_id=eq.${job.id}&kind=eq.player`);
  // Group by player IDENTITY (game + team + number), not by the
  // free-text label: structured fields when the judge provided
  // them, parsed legacy label otherwise (playerKeyOf). Label
  // variants of one player merge into exactly one reel.
  const groups = new Map();
  for (const s of segments) {
    if (!s.player_team && !s.player_number && !s.player_label) continue;
    const key = playerKeyOf(s);
    if (!groups.has(key)) groups.set(key, s);
  }
  const created = [];
  for (const seed of groups.values()) {
    const structured = Boolean(seed.player_team || seed.player_number);
    const label = structured
      ? playerDisplayLabel(seed.player_team, seed.player_number)
      : seed.player_label;
    const reel = {
      user_id: userId,
      job_id: job.id,
      upload_id: job.upload_id,
      kind: "player",
      player_label: label,
      player_team: structured ? seed.player_team ?? null : null,
      player_number: structured ? seed.player_number ?? null : null,
      description: job.prompt || null,
    };
    reel.title = deriveReelTitle(reel, upload);
    created.push(await db.insert("reels", reel));
  }
  return created;
}

export function withPlayerFallback(upload, segments) {
  const featured = upload?.player_name
    ? `${upload.player_name}${upload.jersey_number ? ` #${upload.jersey_number}` : ""}`
    : null;
  return segments.map((s) => ({ ...s, player_label: s.player_label || featured }));
}

export async function processJob(userId, jobId, { frames, posterDataUrl }) {
  const found = await getJob(userId, jobId);
  if (!found) return null;
  const { job } = found;
  const upload = await db.one("uploads", `select=*&id=eq.${job.upload_id}`);
  await db.update("jobs", `id=eq.${jobId}`, { status: "processing", updated_at: new Date().toISOString() });
  try {
    const foundSegments = withPlayerFallback(
      upload,
      await detectMoments({
        frames,
        presets: job.presets,
        prompt: job.prompt,
        duration: upload?.duration_s ? Number(upload.duration_s) : null,
      })
    );
    await db.remove("segments", `job_id=eq.${jobId}`);
    const inserted = [];
    for (const s of foundSegments) {
      inserted.push(
        await db.insert("segments", { ...s, job_id: jobId, upload_id: job.upload_id, user_id: userId })
      );
    }
    await finalizeReels(userId, job, upload, inserted);
    const engine = engineName();
    const done = await db.update("jobs", `id=eq.${jobId}`, {
      status: "done",
      engine,
      error: null,
      updated_at: new Date().toISOString(),
    });
    if (posterDataUrl) {
      await db.update("reels", `job_id=eq.${jobId}`, { poster_url: posterDataUrl, updated_at: new Date().toISOString() });
    }
    return { job: done, segments: inserted, engine };
  } catch (e) {
    await db.update("jobs", `id=eq.${jobId}`, {
      status: "failed",
      error: String(e.message || e).slice(0, 500),
      updated_at: new Date().toISOString(),
    });
    throw e;
  }
}

// Native-video processing path: the backend mints a signed download URL
// for the upload and hands the video itself to a video-capable model.
// Same job/segment lifecycle as the frame path (processJob above).
export async function processJobVideo(userId, jobId, { posterDataUrl } = {}) {
  const found = await getJob(userId, jobId);
  if (!found) return null;
  const { job } = found;
  const upload = await db.one("uploads", `select=*&id=eq.${job.upload_id}`);
  if (!upload) throw new Error("upload not found");
  await db.update("jobs", `id=eq.${jobId}`, { status: "processing", updated_at: new Date().toISOString() });
  try {
    const videoUrl = await createSignedDownload(upload.storage_path, 3600);
    const { segments: detected, usage, model } = await detectMomentsFromVideo({
      videoUrl,
      presets: job.presets,
      prompt: job.prompt,
      duration: upload?.duration_s ? Number(upload.duration_s) : null,
    });
    const foundSegments = withPlayerFallback(upload, detected);
    await db.remove("segments", `job_id=eq.${jobId}`);
    const inserted = [];
    for (const s of foundSegments) {
      inserted.push(
        await db.insert("segments", { ...s, job_id: jobId, upload_id: job.upload_id, user_id: userId })
      );
    }
    await finalizeReels(userId, job, upload, inserted);
    const engine = videoEngineName();
    const done = await db.update("jobs", `id=eq.${jobId}`, {
      status: "done",
      engine,
      error: null,
      updated_at: new Date().toISOString(),
    });
    if (posterDataUrl) {
      await db.update("reels", `job_id=eq.${jobId}`, { poster_url: posterDataUrl, updated_at: new Date().toISOString() });
    }
    return { job: done, segments: inserted, engine, usage, model };
  } catch (e) {
    await db.update("jobs", `id=eq.${jobId}`, {
      status: "failed",
      engine: videoEngineName(),
      error: String(e.message || e).slice(0, 500),
      updated_at: new Date().toISOString(),
    });
    throw e;
  }
}

// Chunked native-video processing for LONG games. A single
// process-video call is bounded by the function's ~60s budget, which
// a full-length match can exceed; this endpoint analyzes one time
// window per call (the caller uploads window renditions of the same
// game under the owner's own storage prefix), offsets the detected
// timestamps back onto the full game's timeline, and APPENDS them to
// the job's segments. Windows are idempotent: re-running a window
// first clears the segments it previously produced. The final call
// passes finalize=true, which rebuilds the player reels and marks
// the job done. Every second of the game is analyzed by the same
// native-video engine — only the windowing differs.
export async function processJobVideoChunk(
  userId,
  jobId,
  { storagePath, offsetS = 0, chunkDurationS = 0, finalize = false, posterDataUrl } = {}
) {
  const found = await getJob(userId, jobId);
  if (!found) return null;
  const { job } = found;
  const upload = await db.one("uploads", `select=*&id=eq.${job.upload_id}`);
  if (!upload) throw new Error("upload not found");
  if (!storagePath || !storagePath.startsWith(`${userId}/`)) {
    const err = new Error("chunk path must live under your own storage prefix");
    err.status = 400;
    throw err;
  }
  const offset = Number(offsetS) || 0;
  const winLen = Number(chunkDurationS) || 0;
  await db.update("jobs", `id=eq.${jobId}`, { status: "processing", updated_at: new Date().toISOString() });
  try {
    const videoUrl = await createSignedDownload(storagePath, 3600);
    const { segments: detected, usage, model } = await detectMomentsFromVideo({
      videoUrl,
      presets: job.presets,
      prompt: job.prompt,
      duration: null, // chunk-local timestamps; clamped after offsetting
    });
    const fullDur = upload?.duration_s ? Number(upload.duration_s) : null;
    const shifted = detected
      .map((s) => ({
        ...s,
        start_s: Math.round((s.start_s + offset) * 10) / 10,
        end_s: Math.round((fullDur ? Math.min(fullDur, s.end_s + offset) : s.end_s + offset) * 10) / 10,
      }))
      .filter((s) => s.end_s > s.start_s);
    const withFallback = withPlayerFallback(upload, shifted);
    // Idempotent window: drop this window's previous segments first.
    if (winLen > 0) {
      await db.remove(
        "segments",
        `job_id=eq.${jobId}&start_s=gte.${offset}&start_s=lt.${offset + winLen}`
      );
    }
    const inserted = [];
    for (const s of withFallback) {
      inserted.push(
        await db.insert("segments", { ...s, job_id: jobId, upload_id: job.upload_id, user_id: userId })
      );
    }
    let doneJob = null;
    if (finalize) {
      const all = await db.list("segments", `select=*&job_id=eq.${jobId}&order=start_s.asc`);
      await finalizeReels(userId, job, upload, all);
      doneJob = await db.update("jobs", `id=eq.${jobId}`, {
        status: "done",
        engine: videoEngineName(),
        error: null,
        updated_at: new Date().toISOString(),
      });
      if (posterDataUrl) {
        await db.update("reels", `job_id=eq.${jobId}`, { poster_url: posterDataUrl, updated_at: new Date().toISOString() });
      }
    }
    return { job: doneJob || job, segments: inserted, engine: videoEngineName(), usage, model, finalize: Boolean(finalize) };
  } catch (e) {
    await db.update("jobs", `id=eq.${jobId}`, {
      status: "failed",
      engine: videoEngineName(),
      error: String(e.message || e).slice(0, 500),
      updated_at: new Date().toISOString(),
    });
    throw e;
  }
}

// Stage-B verification of ONE candidate segment (Dec 4, 2026). The
// caller cuts a narrow clip around the candidate, uploads it under the
// owner's own prefix, and passes its path plus the clip's start offset
// on the full game's timeline. The skeptical verifier (engine.js) must
// see the ball enter the goal/hoop; on success the segment is rewritten
// with the verifier's tight timestamps, label and scorer, and its
// self-reported confidence is cleared (verified evidence replaces the
// percentage). On failure the segment is deleted — unconfirmed
// candidates never reach a reel.
export async function verifyJobSegment(userId, jobId, { segmentId, storagePath, clipStartS = 0 } = {}) {
  const found = await getJob(userId, jobId);
  if (!found) return null;
  const seg = (found.segments || []).find((s) => s.id === segmentId);
  if (!seg) return null;
  if (!storagePath || !storagePath.startsWith(`${userId}/`)) {
    const err = new Error("clip path must live under your own storage prefix");
    err.status = 400;
    throw err;
  }
  const videoUrl = await createSignedDownload(storagePath, 3600);
  const v = await verifyScoreFromVideo({ videoUrl });
  if (!v.verified) {
    await db.remove("segments", `id=eq.${segmentId}`);
    return { verified: false, evidence: v.evidence, segmentId };
  }
  const base = Number(clipStartS) || 0;
  const patch = {
    start_s: Math.round((base + Math.max(0, v.start_s)) * 10) / 10,
    end_s: Math.round((base + Math.max(v.start_s, v.end_s)) * 10) / 10,
    moment_type: "score",
    label: v.label || seg.label,
    player_label: v.player_label || seg.player_label,
    player_team: v.player_team ?? seg.player_team ?? null,
    player_number: v.player_number ?? seg.player_number ?? null,
    confidence: null,
  };
  const updated = await db.update("segments", `id=eq.${segmentId}`, patch);
  return { verified: true, evidence: v.evidence, segment: updated };
}

// Rebuild a job's player reels from its CURRENT segments and mark the
// job done. Used after chunked stage-A + per-candidate verification:
// the segments that remain are exactly the ones that may be served.
export async function finalizeJob(userId, jobId, { posterDataUrl } = {}) {
  const found = await getJob(userId, jobId);
  if (!found) return null;
  const { job } = found;
  const upload = await db.one("uploads", `select=*&id=eq.${job.upload_id}`);
  if (!upload) throw new Error("upload not found");
  const all = await db.list("segments", `select=*&job_id=eq.${jobId}&order=start_s.asc`);
  await finalizeReels(userId, job, upload, all);
  const done = await db.update("jobs", `id=eq.${jobId}`, {
    status: "done",
    engine: videoEngineName(),
    error: null,
    updated_at: new Date().toISOString(),
  });
  if (posterDataUrl) {
    await db.update("reels", `job_id=eq.${jobId}`, { poster_url: posterDataUrl, updated_at: new Date().toISOString() });
  }
  return { job: done, segments: all };
}

// ---------- Player identity ----------
// Entity model: GAME → TEAM (a side within the game) → PLAYER → CLIPS.
// A player's identity is (game, team, player_number). Newer segments
// carry the structured fields player_team + player_number; legacy rows
// carry only the free-text player_label, so identity falls back to
// parsing the label — "white jersey, number 3", "white jersey #3" and
// "white jersey number 3" are the same player. Keys are namespaced by
// era ("s|" structured, "l|" legacy) so the two never collide.
const LEGACY_FILLER = new Set(["number", "no", "jersey", "jerseys", "player", "in", "shirt", "wearing"]);

export function legacyLabelParts(label) {
  if (!label) return { team: "", number: "" };
  const clean = String(label).toLowerCase().replace(/[^a-z0-9 ]/g, " ").replace(/\s+/g, " ").trim();
  const numMatch = clean.match(/(\d+)\s*$/);
  const number = numMatch ? numMatch[1] : "";
  const team = clean
    .replace(/(\d+)\s*$/, "")
    .split(" ")
    .filter((w) => w && !LEGACY_FILLER.has(w))
    .join(" ");
  return { team, number };
}

export function playerKeyOf(row = {}) {
  const team = row.player_team != null ? String(row.player_team).trim().toLowerCase().replace(/\s+/g, " ") : "";
  const number = row.player_number != null && row.player_number !== "" ? String(row.player_number).trim() : "";
  if (team || number) return `s|${team}|${number}`;
  const p = legacyLabelParts(row.player_label);
  return `l|${p.team}|${p.number}`;
}

// Resolve a player reel's identity key against the segments of its
// job: the reel row's own fields win; otherwise seed from a segment
// carrying the reel's exact label (structured rows keep the label in
// sync) and use that segment's identity.
export function reelPlayerKey(reel, jobSegments) {
  if (reel.player_team != null || reel.player_number != null) return playerKeyOf(reel);
  const seed = (jobSegments || []).find((s) => s.player_label && s.player_label === reel.player_label);
  if (seed && (seed.player_team != null || seed.player_number != null)) return playerKeyOf(seed);
  return playerKeyOf(reel);
}

// The structured identity to expose for a player reel: the row's own
// fields, else those of its first identity-matched segment.
function reelPlayerFields(reel, jobSegments) {
  if (reel.player_team != null || reel.player_number != null) {
    return { player_team: reel.player_team ?? null, player_number: reel.player_number ?? null };
  }
  const key = reelPlayerKey(reel, jobSegments);
  const seg = (jobSegments || []).find(
    (s) => playerKeyOf(s) === key && (s.player_team != null || s.player_number != null)
  );
  return {
    player_team: seg?.player_team ?? null,
    player_number: seg?.player_number ?? null,
  };
}

// Segments for a set of jobs, preferring the structured identity
// columns; falls back to the legacy select until those columns exist.
async function segmentsForJobs(jobIds) {
  const filter = `job_id=in.(${jobIds})`;
  try {
    return await db.list("segments", `select=job_id,player_label,player_team,player_number&${filter}`);
  } catch {
    return await db.list("segments", `select=job_id,player_label&${filter}`);
  }
}

export async function listMyReels(userId) {
  const reels = await db.list("reels", `select=*&user_id=eq.${userId}&order=created_at.desc`);
  const enriched = await enrichReels(reels);
  if (!enriched.length) return enriched;
  const premium = await isPremium(userId);
  const jobIds = [...new Set(enriched.map((r) => r.job_id))].join(",");
  const segments = await segmentsForJobs(jobIds);
  return enriched.map((r) => {
    const jobSegments = segments.filter((s) => s.job_id === r.job_id);
    const mine =
      r.kind === "player"
        ? jobSegments.filter((s) => playerKeyOf(s) === reelPlayerKey(r, jobSegments))
        : jobSegments;
    const fields = r.kind === "player" ? reelPlayerFields(r, jobSegments) : {};
    return {
      ...r,
      ...fields,
      kind: r.kind || "game",
      title: deriveReelTitle({ ...r, ...fields }, r.upload),
      moment_count: mine.length,
      locked: r.kind === "player" && !premium,
    };
  });
}

async function enrichReels(reels) {
  if (!reels.length) return reels;
  const ids = reels.map((r) => r.upload_id).join(",");
  const uploads = await db.list("uploads", `select=id,title,team_name,player_name,jersey_number,duration_s&id=in.(${ids})`);
  const byId = Object.fromEntries(uploads.map((u) => [u.id, u]));
  return reels.map((r) => ({ ...r, upload: byId[r.upload_id] || null }));
}

export async function getMyReel(userId, reelId) {
  const reel = await db.one("reels", `select=*&id=eq.${reelId}`);
  if (!reel) return null;
  if (reel.user_id !== userId) {
    const err = new Error("not your reel");
    err.status = 403;
    throw err;
  }
  const allSegments = await db.list("segments", `select=*&job_id=eq.${reel.job_id}&order=start_s.asc`);
  // A player reel's moments are the segments sharing its player
  // identity (game + team + number) — structured fields when present,
  // parsed legacy label otherwise — so label variants of one player
  // merge into a single reel view.
  const reelKey = reel.kind === "player" ? reelPlayerKey(reel, allSegments) : null;
  const reelOut =
    reel.kind === "player" ? { ...reel, ...reelPlayerFields(reel, allSegments) } : reel;
  let segments = allSegments;
  if (reel.kind === "player") {
    segments = allSegments.filter((s) => playerKeyOf(s) === reelKey);
  }
  const upload = await db.one("uploads", `select=*&id=eq.${reel.upload_id}`);
  reelOut.title = deriveReelTitle(reelOut, upload);
  const premium = await isPremium(userId);
  // Sibling reels from the same game, so the reel page surfaces BOTH
  // reel types per the PRD: the game reel and one reel per player
  // (name/jersey + moment count; locked for free owners).
  const jobReels = await db.list("reels", `select=*&job_id=eq.${reel.job_id}&order=created_at.asc`);
  const gameReelRow = jobReels.find((r) => (r.kind || "game") !== "player") || null;
  const gameReel = gameReelRow
    ? { id: gameReelRow.id, title: deriveReelTitle(gameReelRow, upload), moment_count: allSegments.filter((s) => s.included).length }
    : null;
  const playerReels = jobReels
    .filter((r) => r.kind === "player")
    .map((pr) => {
      const prKey = reelPlayerKey(pr, allSegments);
      const prFields = reelPlayerFields(pr, allSegments);
      return {
        id: pr.id,
        player_label: pr.player_label,
        ...prFields,
        title: deriveReelTitle({ ...pr, ...prFields }, upload),
        poster_url: pr.poster_url || null,
        moment_count: allSegments.filter((s) => playerKeyOf(s) === prKey && s.included).length,
        locked: !premium,
      };
    });
  // Partial game reel: while the job is still processing, the
  // pipeline (re)renders the game reel from the makes so far and
  // marks it in job progress. Surface the marker so the reel page
  // labels it honestly — highlights so far, still processing —
  // instead of presenting a partial compilation as the final reel.
  // Playback below already serves rendered_path, i.e. the partial
  // file, so a marked reel is genuinely watchable.
  const jobRow = await db.one("jobs", `select=status,progress&id=eq.${reel.job_id}`);
  const partial =
    jobRow && jobRow.status !== "done" && jobRow.progress?.partialReel
      ? { makes: jobRow.progress.partialReel.makes, at: jobRow.progress.partialReel.at }
      : null;
  // Locked player reel (free owner): segment metadata (labels,
  // timestamps, counts) stays visible as the Premium teaser, but NO
  // signed playback URL is minted — playback is blocked server-side.
  const locked = reel.kind === "player" && !premium;
  if (locked) return { reel: reelOut, segments, upload, playbackUrl: null, locked: true, playerReels, gameReel, partial };
  // Playback serves the reel's RENDERED standalone file when one
  // exists (a compiled MP4 of just the moments), never timestamp
  // seeks over the full-game master. Segments then carry cumulative
  // play offsets inside the rendered file plus their own clip URLs.
  const url = await createSignedDownload(reel.rendered_path || upload.storage_path);
  const scoped = allSegments.filter((s) => s.included);
  const scopedForReel = reel.kind === "player" ? scoped.filter((s) => playerKeyOf(s) === reelKey) : scoped;
  const enriched = await withPlaybackOffsets(scopedForReel, Boolean(reel.rendered_path));
  const byId = new Map(enriched.map((s) => [s.id, s]));
  const outSegments = segments.map((s) => byId.get(s.id) || s);
  return { reel: reelOut, segments: outSegments, upload, playbackUrl: url, locked: false, playerReels, gameReel, partial };
}

// Annotate segments for playback against a rendered reel file: each
// segment gets cumulative play_start_s/play_end_s inside the rendered
// compilation (its position there, not its game timestamp), and a
// signed clipUrl when the moment has its own rendered clip file.
async function withPlaybackOffsets(segments, rendered) {
  let acc = 0;
  const out = segments.map((s) => {
    const dur = Math.max(0, Number(s.end_s) - Number(s.start_s));
    const seg = { ...s };
    if (rendered) {
      seg.play_start_s = Math.round(acc * 10) / 10;
      seg.play_end_s = Math.round((acc + dur) * 10) / 10;
    }
    acc += dur;
    return seg;
  });
  // Signing is one storage round trip per clip; a full game reel
  // carries ~70, so sign them in parallel (order is preserved —
  // Promise.all resolves in input order) instead of serially.
  await mapLimit(out, 8, async (seg, i) => {
    if (segments[i].clip_path) seg.clipUrl = await signWithRetry(segments[i].clip_path);
  });
  return out;
}

// Run `fn` over `items` with at most `limit` in flight at once,
// preserving order. Unbounded fan-out against Supabase storage gets
// throttled (429 SlowDown — "too many connections"), so every
// parallel batch in the sample assembly goes through here.
async function mapLimit(items, limit, fn) {
  const out = new Array(items.length);
  let next = 0;
  async function worker() {
    while (next < items.length) {
      const i = next;
      next += 1;
      out[i] = await fn(items[i], i);
    }
  }
  await Promise.all(Array.from({ length: Math.min(limit, items.length) }, worker));
  return out;
}

// Sign a download URL, retrying the transient 429 SlowDown the
// storage API returns under connection pressure (bounded: 3 tries,
// growing backoff). Any other failure propagates immediately.
async function signWithRetry(path) {
  let delay = 300;
  for (let attempt = 0; ; attempt += 1) {
    try {
      return await createSignedDownload(path);
    } catch (e) {
      if (attempt >= 2 || !String(e && e.message).includes("429")) throw e;
      await new Promise((r) => setTimeout(r, delay));
      delay *= 2;
    }
  }
}

export function slugify(title, id) {
  const base = (title || "reel").toLowerCase().replace(/[^a-z0-9]+/g, "-").replace(/^-+|-+$/g, "").slice(0, 40) || "reel";
  return `${base}-${id.slice(0, 6)}`;
}

// NOTE: there is deliberately no reel-editing surface (no title edits,
// no publish toggle, no segment curation). The PRD puts reel editing
// out of scope. Reels are never public: sharing by email (shareReel
// below) records the named recipients only — it creates no link.

// ---------- Sharing by email ----------
// Records a share (recipients + reel + timestamp). That is all it
// does: no public link is created, returned, or implied. Email
// DELIVERY is not wired for this app (no sending provider
// configured), so the API says so plainly — recipients recorded,
// nothing sent.
const EMAIL_RE = /^[^\s@]+@[^\s@]+\.[^\s@]+$/;

export async function shareReel(userId, reelId, { recipients }) {
  const reel = await db.one("reels", `select=*&id=eq.${reelId}`);
  if (!reel) return null;
  if (reel.user_id !== userId) {
    const err = new Error("not your reel");
    err.status = 403;
    throw err;
  }
  const emails = [...new Set((recipients || []).map((e) => String(e).trim().toLowerCase()).filter(Boolean))];
  if (!emails.length) {
    const err = new Error("add at least one recipient email");
    err.status = 400;
    throw err;
  }
  const bad = emails.filter((e) => !EMAIL_RE.test(e));
  if (bad.length) {
    const err = new Error(`invalid email address: ${bad[0]}`);
    err.status = 400;
    throw err;
  }
  const premium = await isPremium(userId);
  if (!premium) {
    if (reel.kind === "player") {
      throw upgradeError("Individual player reels are a Premium feature — upgrade to share them.");
    }
    if (emails.length > FREE_MAX_RECIPIENTS) {
      throw upgradeError(
        `Free plan shares a game reel with up to ${FREE_MAX_RECIPIENTS} people — you listed ${emails.length}. Upgrade to Premium to share with everyone.`
      );
    }
  }
  if (emails.length > MAX_RECIPIENTS) {
    const err = new Error(`too many recipients (max ${MAX_RECIPIENTS})`);
    err.status = 400;
    throw err;
  }
  // Sharing records the named recipients ONLY. Per the PRD, a share
  // is a coach naming the people a reel goes to — it creates no
  // public link, publishes nothing, and returns no URL. Email
  // DELIVERY is not wired yet (no sending provider configured), so
  // the API says so plainly: recipients are recorded, nothing was
  // sent, and nothing pretends otherwise.
  const share = await db.insert("shares", { user_id: userId, reel_id: reelId, recipients: emails });
  return {
    share,
    recipients: emails,
    emailDelivery: "not_configured",
  };
}

export async function listShares(userId, reelId) {
  const reel = await db.one("reels", `select=*&id=eq.${reelId}`);
  if (!reel) return null;
  if (reel.user_id !== userId) {
    const err = new Error("not your reel");
    err.status = 403;
    throw err;
  }
  return db.list("shares", `select=*&reel_id=eq.${reelId}&order=created_at.desc`);
}

// ---------- Sharing a single clip ----------
// A clip (one segment) is shareable the same way a reel is: named
// email recipients, recorded only, no link created, no email sent.
// The share row references the segment and the reel it was shared
// from (the game reel by default), so it also surfaces in that
// reel's share history. Tier rules follow the context reel: sharing
// from a player reel is a Premium move; sharing from the game reel
// follows the game-reel limits.
export async function shareSegment(userId, segmentId, { recipients, reelId } = {}) {
  const seg = await db.one("segments", `select=*&id=eq.${segmentId}`);
  if (!seg) return null;
  if (seg.user_id !== userId) {
    const err = new Error("not your clip");
    err.status = 403;
    throw err;
  }
  // Resolve the context reel: the one the user shared from, validated
  // against the segment's game; default is the game's game reel.
  let context = null;
  if (reelId) {
    context = await db.one("reels", `select=*&id=eq.${reelId}`);
    if (!context || context.user_id !== userId || context.job_id !== seg.job_id) {
      const err = new Error("that reel doesn't contain this clip");
      err.status = 400;
      throw err;
    }
    if (context.kind === "player") {
      const jobSegments = await db.list("segments", `select=*&job_id=eq.${seg.job_id}`);
      if (playerKeyOf(seg) !== reelPlayerKey(context, jobSegments)) {
        const err = new Error("that reel doesn't contain this clip");
        err.status = 400;
        throw err;
      }
    }
  } else {
    const jobReels = await db.list("reels", `select=*&job_id=eq.${seg.job_id}`);
    context = jobReels.find((r) => (r.kind || "game") !== "player") || jobReels[0] || null;
    if (!context) return null;
  }
  const emails = [...new Set((recipients || []).map((e) => String(e).trim().toLowerCase()).filter(Boolean))];
  if (!emails.length) {
    const err = new Error("add at least one recipient email");
    err.status = 400;
    throw err;
  }
  const bad = emails.filter((e) => !EMAIL_RE.test(e));
  if (bad.length) {
    const err = new Error(`invalid email address: ${bad[0]}`);
    err.status = 400;
    throw err;
  }
  const premium = await isPremium(userId);
  if (!premium) {
    if (context.kind === "player") {
      throw upgradeError("Individual player reels are a Premium feature — upgrade to share their clips.");
    }
    if (emails.length > FREE_MAX_RECIPIENTS) {
      throw upgradeError(
        `Free plan shares with up to ${FREE_MAX_RECIPIENTS} people — you listed ${emails.length}. Upgrade to Premium to share with everyone.`
      );
    }
  }
  if (emails.length > MAX_RECIPIENTS) {
    const err = new Error(`too many recipients (max ${MAX_RECIPIENTS})`);
    err.status = 400;
    throw err;
  }
  const share = await db.insert("shares", {
    user_id: userId,
    reel_id: context.id,
    segment_id: segmentId,
    recipients: emails,
  });
  return {
    share,
    recipients: emails,
    emailDelivery: "not_configured",
  };
}

export async function listSegmentShares(userId, segmentId) {
  const seg = await db.one("segments", `select=*&id=eq.${segmentId}`);
  if (!seg) return null;
  if (seg.user_id !== userId) {
    const err = new Error("not your clip");
    err.status = 403;
    throw err;
  }
  return db.list("shares", `select=*&segment_id=eq.${segmentId}&order=created_at.desc`);
}

// NOTE: there is deliberately no gallery/discovery surface. The
// product has no community concept: a reel is reachable only by its
// owner (and, once email delivery exists, by its named recipients).
// There are no public reel links. The ONE public exception is the
// landing-page sample below — a single designated game, not a listing.

// The landing-page sample: exactly one designated game — the newest
// upload titled "Sample Game…" that has published reels. Returns the
// game reel and the individual player reels cut from that one game,
// each in the same shape as getPublicReel. Nothing else is listed.
//
// Assembly is expensive: it signs a playback URL for the game reel,
// every player reel, and every moment clip — hundreds of storage
// round trips, ~15s uncached. The designated sample changes only
// when a new sample game is published, so the assembled payload is
// cached in memory. Signed URLs live 3600s; a 900s TTL keeps every
// URL the cache serves comfortably inside its lifetime. The cache
// holds the in-flight promise so concurrent cold requests share one
// assembly, and a failed assembly is evicted immediately rather
// than poisoning the cache for the full TTL.
const SAMPLE_CACHE_TTL_MS = 900_000;
let sampleCache = null; // { at, promise } | null

export async function getSampleGame() {
  if (sampleCache && Date.now() - sampleCache.at < SAMPLE_CACHE_TTL_MS) {
    return sampleCache.promise;
  }
  const promise = assembleSampleGame();
  sampleCache = { at: Date.now(), promise };
  promise.catch(() => {
    if (sampleCache && sampleCache.promise === promise) sampleCache = null;
  });
  return promise;
}

async function assembleSampleGame() {
  const uploads = await db.list(
    "uploads",
    "select=*&title=ilike.Sample%20Game*&order=created_at.desc"
  );
  for (const up of uploads) {
    const reels = await db.list(
      "reels",
      `select=*&upload_id=eq.${up.id}&published=eq.true&order=created_at.asc`
    );
    // The sample story needs BOTH reel kinds published; an upload
    // with only a shared game reel is not the sample.
    if (!reels.some((r) => r.kind === "player")) continue;
    const game = reels.find((r) => (r.kind || "game") !== "player") || reels[0];
    const gameFull = await getPublicReel(game.slug);
    if (!gameFull) continue;
    // Player reels are independent assemblies — fetch them in
    // parallel, but bounded: an unbounded fan-out (34 reels × their
    // own queries and clip signing) trips Supabase's connection
    // limiter (429 SlowDown) and the whole assembly fails.
    const playerFulls = await mapLimit(
      reels.filter((r) => r.kind === "player"),
      6,
      (p) => getPublicReel(p.slug)
    );
    const playerReels = playerFulls.filter(Boolean);
    return hoistSharedPoster({
      upload: {
        id: up.id,
        title: up.title,
        team_name: up.team_name,
        duration_s: up.duration_s,
      },
      gameReel: gameFull,
      playerReels,
    });
  }
  return null;
}

// Every reel cut from one game currently carries the same poster
// frame, stored on each reel row as a ~200KB base64 data URI.
// Repeated across the game reel + ~33 player reels it made up ~6.8MB
// of the ~7MB sample payload. When every poster's identical, hoist
// it to a single top-level `samplePoster` and null the per-reel
// copies; the client fills it back in. Distinct posters (a future
// sample with per-player frames) stay per-reel, untouched.
function hoistSharedPoster(sample) {
  const reels = [sample.gameReel, ...sample.playerReels].map((r) => r && r.reel).filter(Boolean);
  const posters = reels.map((r) => r.poster_url).filter(Boolean);
  if (!posters.length || !posters.every((p) => p === posters[0])) return sample;
  for (const r of reels) r.poster_url = null;
  return { ...sample, samplePoster: posters[0] };
}

export async function getPublicReel(slug) {
  const reel = await db.one("reels", `select=*&slug=eq.${encodeURIComponent(slug)}&published=eq.true`);
  if (!reel) return null;
  let segments = await db.list(
    "segments",
    `select=*&job_id=eq.${reel.job_id}&included=eq.true&order=start_s.asc`
  );
  if (reel.kind === "player") {
    const key = reelPlayerKey(reel, segments);
    segments = segments.filter((s) => playerKeyOf(s) === key);
  }
  const upload = await db.one("uploads", `select=id,title,team_name,player_name,jersey_number,duration_s,storage_path&id=eq.${reel.upload_id}`);
  // Serve the rendered standalone compilation when the reel has one;
  // the master is only the fallback for unrendered legacy reels.
  const url = await signWithRetry(reel.rendered_path || upload.storage_path);
  const reelOut = { ...reel, title: deriveReelTitle(reel, upload) };
  return { reel: reelOut, segments: await withPlaybackOffsets(segments, Boolean(reel.rendered_path)), upload, playbackUrl: url };
}
