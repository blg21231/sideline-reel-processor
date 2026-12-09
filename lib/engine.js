// Moment-detection engine — ONE interface, two implementations.
//
//  - OpenRouter (production path): frames + the user's criteria go to a
//    vision model via OpenRouter; the key lives only in this backend's
//    env (OPENROUTER_API_KEY). Model is configurable (OPENROUTER_MODEL).
//  - Fallback (verification only): a DETERMINISTIC detector used when no
//    OpenRouter key is configured. It is clearly labeled everywhere it
//    surfaces (job.engine = "fallback", UI badge) — it does NOT pretend
//    to be AI. It exists so the pipeline can be verified end-to-end
//    before the key is provisioned.

const OR_KEY = process.env.OPENROUTER_API_KEY;
// Frame path is a FALLBACK only (used when native video fails). Its model
// must be a proven vision model: google/gemini-3.5-flash (verified Dec 2,
// Addendum 2). DeepSeek v4.1 Flash returned ZERO segments on identical
// frames (Addendum 3) and must never be a default again.
const OR_MODEL = process.env.OPENROUTER_MODEL || "google/gemini-3.5-flash";

export function engineName() {
  return OR_KEY ? "openrouter" : "fallback";
}
export function frameModelName() {
  return OR_MODEL;
}

function clampSegment(t, duration) {
  const start = Math.max(0, t - 2);
  const end = duration ? Math.min(duration, t + 4) : t + 4;
  return { start_s: Math.round(start * 10) / 10, end_s: Math.round(end * 10) / 10 };
}

function fmt(t) {
  const m = Math.floor(t / 60);
  const s = Math.floor(t % 60);
  return `${m}:${String(s).padStart(2, "0")}`;
}

// ---- deterministic fallback detector ----
function hashCode(str) {
  let h = 0;
  for (let i = 0; i < str.length; i++) h = (Math.imul(31, h) + str.charCodeAt(i)) | 0;
  return Math.abs(h);
}

function fallbackDetect({ frames, presets, prompt, duration }) {
  const types = presets && presets.length ? presets : ["highlight"];
  const seed = hashCode(prompt || types.join(","));
  let out = [];
  frames.forEach((f, i) => {
    const h = hashCode(`${seed}:${i}:${Math.round(f.t * 10)}`);
    if (h % 10 < 6) {
      const type = types[h % types.length];
      out.push({
        ...clampSegment(f.t, duration),
        moment_type: type,
        label: `${type[0].toUpperCase() + type.slice(1)} — moment at ${fmt(f.t)}`,
        confidence: Math.round((0.55 + (h % 39) / 100) * 100) / 100,
      });
    }
  });
  if (out.length < 2 && frames.length >= 2) {
    // Guarantee a watchable reel even when the hash is unkind.
    for (const i of [Math.floor(frames.length / 3), Math.floor((2 * frames.length) / 3)]) {
      const f = frames[i];
      out.push({
        ...clampSegment(f.t, duration),
        moment_type: types[0],
        label: `${types[0][0].toUpperCase() + types[0].slice(1)} — moment at ${fmt(f.t)}`,
        confidence: 0.6,
      });
    }
    out.sort((a, b) => a.start_s - b.start_s);
  }
  return out;
}

// ---- OpenRouter vision detector ----
async function openrouterDetect({ frames, presets, prompt, duration }) {
  const criteria = [
    presets && presets.length ? `Moment types wanted: ${presets.join(", ")}.` : "Moment types wanted: any highlight-worthy moment.",
    prompt ? `The user describes what they want as: "${prompt}".` : "",
    "You are given sampled frames from a youth-sports game video, each labeled with its timestamp in seconds.",
    "Return ONLY a JSON array. One element per frame that matches the criteria: {\"frame\": <index>, \"moment_type\": \"<one of the wanted types or 'highlight'>\", \"label\": \"<short label>\", \"confidence\": <0..1>}.",
    "If no frame matches, return []. Do not include any other text.",
  ].join("\n");

  const content = [{ type: "text", text: criteria }];
  frames.forEach((f, i) => {
    content.push({ type: "text", text: `Frame ${i} at t=${f.t}s:` });
    content.push({ type: "image_url", image_url: { url: f.dataUrl } });
  });

  const res = await fetch("https://openrouter.ai/api/v1/chat/completions", {
    method: "POST",
    headers: {
      Authorization: `Bearer ${OR_KEY}`,
      "Content-Type": "application/json",
      "X-Title": "SidelineReel",
    },
    body: JSON.stringify({
      model: OR_MODEL,
      messages: [{ role: "user", content }],
      temperature: 0.2,
    }),
    signal: AbortSignal.timeout(55000),
  });
  if (!res.ok) throw new Error(`OpenRouter ${res.status}: ${(await res.text()).slice(0, 300)}`);
  const data = await res.json();
  const text = data.choices?.[0]?.message?.content || "[]";
  const jsonStr = text.slice(text.indexOf("["), text.lastIndexOf("]") + 1);
  const picks = JSON.parse(jsonStr);
  return picks
    .filter((p) => frames[p.frame])
    .map((p) => ({
      ...clampSegment(frames[p.frame].t, duration),
      moment_type: p.moment_type || "highlight",
      label: p.label || `Highlight at ${fmt(frames[p.frame].t)}`,
      confidence: typeof p.confidence === "number" ? p.confidence : 0.7,
    }))
    .sort((a, b) => a.start_s - b.start_s);
}

export async function detectMoments(input) {
  if (OR_KEY) return openrouterDetect(input);
  return fallbackDetect(input);
}

// ---- OpenRouter NATIVE VIDEO detector ----
// Sends the video itself (via a signed URL) instead of sampled frames.
// Model is configurable (OPENROUTER_VIDEO_MODEL), defaulting to a cheap
// video-capable model. Returns { segments, usage, model } so callers can
// record cost signals — the frame path's job record doesn't expose usage.
// PRIMARY pipeline (Addendum 4 benchmark): google/gemini-3.1-flash-lite
// genuinely ingests native video (video_tokens 1452, real segments,
// ~$0.0005/clip, fastest). qwen/qwen3.7-flash's provider never tokenized
// the video (video_tokens 0) — do not default to it.
const OR_VIDEO_MODEL = process.env.OPENROUTER_VIDEO_MODEL || "google/gemini-3.1-flash-lite";

export function videoEngineName() {
  return OR_KEY ? "openrouter-video" : "fallback";
}
export function videoModelName() {
  return OR_VIDEO_MODEL;
}

// ---- Scoring-only criteria (Dec 4, 2026) ----
// The product's MVP promise is the game's SCORING plays — soccer goals,
// basketball made baskets, the equivalent in any sport. The previous
// criteria ("any highlight-worthy moment", plus a seed prompt asking
// for "the best scoring chances") made the model narrate attacking
// possessions as highlights: 83 confident non-goals on the first sample
// game. Detection is now strict by construction, and every candidate it
// emits still has to survive verifyScoreFromVideo (below) plus a human
// frame check before it is featured.
const SCORING_RULES = [
  "You are given a youth-sports game video. Find ONLY completed scoring plays — the moments where points are actually scored. Nothing else counts.",
  "A score is: SOCCER — the ball fully crosses the goal line into the net. BASKETBALL — the ball passes down through the hoop (a made field goal or a made free throw). For any other sport, the equivalent completed scoring play.",
  "NOT scores — never report these, however exciting they look: kickoffs, tip-offs and other restarts; attacks, drives or possessions that do not end in a score; shots that miss; shots saved by a goalkeeper or blocked; fouls; missed free throws; warm-ups; celebrations where you did not clearly see the score itself first.",
  "Be strict and skeptical: report a moment ONLY when you can clearly see the ball enter the goal or pass through the hoop. If you are unsure, leave it out — an empty list is a good answer, a wrong moment is a failure.",
  "Bracket each score tightly: start_s a few seconds before the shot is taken, end_s a few seconds after the ball goes in, including the immediate reaction.",
].join("\n");

export async function detectMomentsFromVideo({ videoUrl, presets, prompt, duration }) {
  if (!OR_KEY) throw new Error("OPENROUTER_API_KEY not configured");
  const criteria = [
    SCORING_RULES,
    presets && presets.length ? `Scoring plays wanted: ${presets.join(", ")}.` : "",
    prompt ? `Context from the user: "${prompt}". The scoring-only rules above still apply in full.` : "",
    duration ? `This video is ${duration} seconds long; all timestamps are seconds into it.` : "",
    "Return ONLY a JSON array. One element per score: {\"start_s\": <seconds>, \"end_s\": <seconds>, \"moment_type\": \"score\", \"label\": \"<short label naming the score, e.g. 'Made basket' or 'Goal'>\", \"confidence\": <0..1>, \"player\": \"<the scorer, identified by jersey color and number when visible, e.g. 'Blue #7'; otherwise a short distinctive description like 'player in red shirt'>\"}.",
    "Always include your best identification of the scorer in \"player\". If there are no scores, return []. Do not include any other text.",
  ].join("\n");

  const content = [
    { type: "text", text: criteria },
    { type: "video_url", video_url: { url: videoUrl } },
  ];

  const res = await fetch("https://openrouter.ai/api/v1/chat/completions", {
    method: "POST",
    headers: {
      Authorization: `Bearer ${OR_KEY}`,
      "Content-Type": "application/json",
      "X-Title": "SidelineReel",
    },
    body: JSON.stringify({
      model: OR_VIDEO_MODEL,
      messages: [{ role: "user", content }],
      temperature: 0.1,
    }),
    signal: AbortSignal.timeout(55000),
  });
  if (!res.ok) throw new Error(`OpenRouter ${res.status}: ${(await res.text()).slice(0, 300)}`);
  const data = await res.json();
  const text = data.choices?.[0]?.message?.content || "[]";
  const jsonStr = text.slice(text.indexOf("["), text.lastIndexOf("]") + 1);
  const picks = JSON.parse(jsonStr);
  const segments = picks
    .filter((p) => typeof p.start_s === "number" && typeof p.end_s === "number" && p.end_s > p.start_s)
    .map((p) => ({
      start_s: Math.round(Math.max(0, p.start_s) * 10) / 10,
      end_s: Math.round((duration ? Math.min(duration, p.end_s) : p.end_s) * 10) / 10,
      moment_type: "score",
      label: p.label || "Score",
      confidence: typeof p.confidence === "number" ? p.confidence : 0.7,
      player_label: typeof p.player === "string" && p.player.trim() ? p.player.trim().slice(0, 60) : null,
    }))
    .sort((a, b) => a.start_s - b.start_s);
  return { segments, usage: data.usage || null, model: data.model || OR_VIDEO_MODEL };
}

// ---- Stage B: skeptical verification of ONE candidate score ----
// The caller hands over a NARROW clip cut around a stage-A candidate
// (clip-local timestamps start at 0). This pass is deliberately framed
// as fact-checking, not detection: it must produce direct visual
// evidence (ball through hoop / into net) or reject. Only verified
// candidates may be served as scores.
// ---- Two-stage judging models (Dec 7, 2026 finish build) ----
// Stage 1 — TRIAGE (OR_TRIAGE_MODEL, default google/gemini-3.1-flash-lite):
// a fast, recall-oriented pass over EVERY window. Its only question
// is "could this window contain a completed score?" — when in doubt
// it says yes. Non-candidates are settled without ever touching the
// expensive model. Stage 2 — VERIFY (OR_JUDGE_MODEL, default
// google/gemini-3.5-flash): the strict precision-first judge below,
// unchanged — positive evidence required, borderline is out — but
// it now runs ONLY on triage candidates, and its verdicts alone
// become segments. The Dec 4, 2026 single-pass design ran the strong
// model on every window (~40s/call, ~0.5–1 window/min sustained);
// triage is what makes a full game finishable.
const OR_JUDGE_MODEL = process.env.OPENROUTER_JUDGE_MODEL || "google/gemini-3.5-flash";
const OR_TRIAGE_MODEL = process.env.OPENROUTER_TRIAGE_MODEL || "google/gemini-3.1-flash-lite";

export function judgeModelName() {
  return OR_JUDGE_MODEL;
}
export function triageModelName() {
  return OR_TRIAGE_MODEL;
}

// ---- Structured player attribution (Dec 4, 2026 data model) ----
// A PLAYER is an identity, not a string: game + team + player_number.
// The judge returns the scorer as an object; these helpers normalize
// whatever comes back into (player_team, player_number) and DERIVE
// the one canonical display label from the fields, so the same
// player can never fragment into "white jersey number 3" vs
// "white jersey, number 3" again. Nulls when unreadable — never a
// guess.
export function playerDisplayLabel(team, number) {
  const t = typeof team === "string" ? team.trim().replace(/\s+/g, " ").toLowerCase() : "";
  const n = number != null && String(number).trim() ? String(number).trim() : "";
  if (t && n) return `${t} #${n}`;
  if (t) return t;
  if (n) return `#${n}`;
  return null;
}

export function normalizePlayer(raw) {
  if (!raw) return { player_team: null, player_number: null, player_label: null };
  if (typeof raw === "object") {
    const team =
      typeof raw.team === "string" && raw.team.trim()
        ? raw.team.trim().replace(/\s+/g, " ").toLowerCase().slice(0, 60)
        : null;
    const num =
      raw.player_number != null && String(raw.player_number).trim()
        ? String(raw.player_number).trim().slice(0, 8)
        : null;
    return { player_team: team, player_number: num, player_label: playerDisplayLabel(team, num) };
  }
  if (typeof raw === "string" && raw.trim()) {
    // Tolerated for robustness only: a free-text scorer stays a
    // label; it does NOT become a structured identity.
    return { player_team: null, player_number: null, player_label: raw.trim().slice(0, 60) };
  }
  return { player_team: null, player_number: null, player_label: null };
}

const JUDGE_RULES = [
  "You are the highlights judge for a youth-sports product. You are given one short clip from a game (a two-panel zoom: the LEFT and RIGHT halves of the court side by side, enlarged, so the ball at the hoop is as visible as the footage allows). Report ONLY completed scoring plays that are CLEARLY visible in this clip. Nothing else.",
  "A score counts ONLY if you can see its OUTCOME inside this same clip. At least one of these two things must actually happen on screen: (a) the ball visibly enters the hoop and passes down through it, with the net moving as the ball goes through (basketball: made field goal or made free throw), or fully crosses into the net (soccer); or (b) a scoreboard visible in the clip whose score increments because of this play. Seeing a shot released, in flight, or near the hoop is NOT evidence — only the seen outcome counts.",
  "NOT scores — never report these: a shot in flight whose outcome you do not see; the ball hitting the rim or backboard without going in; shots that miss or are blocked/saved; a shot released so late in the clip that its outcome falls outside the clip; any attempt whose outcome cannot be seen for any reason (cut off, obscured, out of frame, too far away to tell); drives, attacks or possessions without a visible score; kickoffs/tip-offs/restarts; dead balls; warm-ups; celebrations where the score itself is not visible first. If the outcome is not seen, it is NOT a make — no exceptions.",
  "Be strict: if you are not certain the ball went in, leave it out. Borderline is OUT. An empty list is a good answer; a wrong moment is a failure. A shorter true list beats a longer padded one.",
  "Bracket each score tightly: start_s a few seconds before the shot, end_s a few seconds after the ball goes in, in clip-local seconds.",
].join("\n");

export async function judgeScoresFromVideo({ videoUrl, prompt, duration }) {
  if (!OR_KEY) throw new Error("OPENROUTER_API_KEY not configured");
  const criteria = [
    JUDGE_RULES,
    prompt ? `Context from the user: "${prompt}". The strict rules above still apply in full.` : "",
    duration ? `This clip is ${duration} seconds long; all timestamps are clip-local seconds.` : "",
    "Attribute each score to its scorer as a STRUCTURED player object: \"player\": {\"team\": \"<the scorer's side as a jersey descriptor, e.g. 'white jerseys' or 'green jerseys'>\", \"player_number\": \"<the scorer's jersey number as a string, e.g. '3'>\"}. If you cannot read the number, player_number is null — never guess a number. If you cannot tell which side scored, player is null.",
    "Return ONLY a JSON array. One element per score: {\"start_s\": <seconds>, \"end_s\": <seconds>, \"label\": \"<short label naming the score, e.g. 'Made basket' or 'Goal'>\", \"player\": {\"team\": \"<jersey descriptor or null>\", \"player_number\": \"<number as string or null>\"}}.",
    "If there are no clear scores, return []. Do not include any other text.",
  ].join("\n");
  const content = [
    { type: "text", text: criteria },
    { type: "video_url", video_url: { url: videoUrl } },
  ];
  let res;
  try {
    res = await fetch("https://openrouter.ai/api/v1/chat/completions", {
      method: "POST",
      headers: {
        Authorization: `Bearer ${OR_KEY}`,
        "Content-Type": "application/json",
        "X-Title": "SidelineReel",
      },
      body: JSON.stringify({
        model: OR_JUDGE_MODEL,
        messages: [{ role: "user", content }],
        temperature: 0,
      }),
      signal: AbortSignal.timeout(40000),
    });
  } catch (e) {
    // undici throws a bare "fetch failed" whose CAUSE carries the
    // real reason (TimeoutError, ECONNRESET, DNS...). Surface it —
    // a judge failure must be self-describing (Dec 4, 2026 incident:
    // hours lost to an opaque "fetch failed").
    const cause = e?.cause ? ` [cause: ${e.cause.name || ""} ${e.cause.message || e.cause}]` : "";
    throw new Error(`OpenRouter judge fetch failed: ${e?.message || e}${cause}`);
  }
  if (!res.ok) throw new Error(`OpenRouter ${res.status}: ${(await res.text()).slice(0, 300)}`);
  const data = await res.json();
  const text = data.choices?.[0]?.message?.content || "[]";
  const jsonStr = text.slice(text.indexOf("["), text.lastIndexOf("]") + 1);
  const picks = JSON.parse(jsonStr);
  const segments = picks
    .filter((p) => typeof p.start_s === "number" && typeof p.end_s === "number" && p.end_s > p.start_s)
    .map((p) => ({
      start_s: Math.round(Math.max(0, p.start_s) * 10) / 10,
      end_s: Math.round((duration ? Math.min(duration, p.end_s) : p.end_s) * 10) / 10,
      moment_type: "score",
      label: typeof p.label === "string" && p.label.trim() ? p.label.trim().slice(0, 80) : "Score",
      confidence: null,
      ...normalizePlayer(p.player),
    }))
    .sort((a, b) => a.start_s - b.start_s);
  return { segments, usage: data.usage || null, model: data.model || OR_JUDGE_MODEL };
}

// ---- Stage 1: triage — could this window contain a score? ----
// Recall-oriented by design: the cost of a false candidate is one
// strict verification call; the cost of a false negative is a lost
// highlight. Runs on the RAW spliced window (no zoom render — the
// zoom is a verify-stage input, and rendering zooms for windows
// triage rejects would burn the CPU budget the two-stage design
// exists to save). Returns the tentative scorer attribution the
// model could read; the verify stage makes the final attribution.
const TRIAGE_RULES = [
  "You are the triage scout for a youth-sports highlights product. You are given one short clip from a game. Your ONLY job: decide whether this clip COULD contain a completed scoring play. You are not the final judge — a strict verifier re-checks every candidate you pass.",
  "Answer candidate=true if there is ANY reasonable chance of a score in this clip: a shot released toward the hoop or goal; the ball near, at, or through the hoop or in the net; a drive or fast break that reaches the rim or goalmouth; a free throw being taken; a scoreboard that may have changed; players celebrating immediately after a shot.",
  "Answer candidate=false ONLY when the clip clearly contains no scoring action at all: play far from the hoop/goal with no shot, a restart or dead ball with no shot taken, warm-ups, the ball out of play, a possession that visibly ends without any attempt.",
  "When in doubt, answer candidate=true. A false alarm costs one second look; a missed score is lost forever.",
].join("\n");

export async function triageWindowFromVideo({ videoUrl, prompt, duration }) {
  if (!OR_KEY) throw new Error("OPENROUTER_API_KEY not configured");
  const criteria = [
    TRIAGE_RULES,
    prompt ? `Context from the user: "${prompt}".` : "",
    duration ? `This clip is ${duration} seconds long.` : "",
    "If candidate=true, give your tentative read of the scorer: \"player\": {\"team\": \"<jersey descriptor, e.g. 'white jerseys', or null>\", \"player_number\": \"<jersey number as a string, or null — never guess>\"}. If candidate=false, player is null.",
    "Return ONLY a JSON object: {\"candidate\": <true|false>, \"player\": {\"team\": \"<jersey descriptor or null>\", \"player_number\": \"<number as string or null>\"} | null}. Do not include any other text.",
  ].join("\n");
  const content = [
    { type: "text", text: criteria },
    { type: "video_url", video_url: { url: videoUrl } },
  ];
  let res;
  try {
    res = await fetch("https://openrouter.ai/api/v1/chat/completions", {
      method: "POST",
      headers: {
        Authorization: `Bearer ${OR_KEY}`,
        "Content-Type": "application/json",
        "X-Title": "SidelineReel",
      },
      body: JSON.stringify({
        model: OR_TRIAGE_MODEL,
        messages: [{ role: "user", content }],
        temperature: 0,
      }),
      signal: AbortSignal.timeout(30000),
    });
  } catch (e) {
    const cause = e?.cause ? ` [cause: ${e.cause.name || ""} ${e.cause.message || e.cause}]` : "";
    throw new Error(`OpenRouter triage fetch failed: ${e?.message || e}${cause}`);
  }
  if (!res.ok) throw new Error(`OpenRouter ${res.status}: ${(await res.text()).slice(0, 300)}`);
  const data = await res.json();
  // The model must actually INGEST the video: a provider that
  // silently drops it answers from nothing (the qwen failure mode,
  // Addendum 4). When the usage block reports video tokens, zero is
  // a hard failure — never a "no candidate" verdict.
  const videoTokens =
    data.usage?.prompt_tokens_details?.video_tokens ??
    data.usage?.input_tokens_details?.video_tokens ??
    null;
  if (videoTokens != null && Number(videoTokens) === 0) {
    throw new Error("triage model ingested no video (video_tokens=0)");
  }
  const text = data.choices?.[0]?.message?.content || "{}";
  const jsonStr = text.slice(text.indexOf("{"), text.lastIndexOf("}") + 1);
  const obj = JSON.parse(jsonStr);
  return {
    candidate: obj.candidate === true,
    ...normalizePlayer(obj.candidate === true ? obj.player : null),
    usage: data.usage || null,
    videoTokens,
    model: data.model || OR_TRIAGE_MODEL,
  };
}

export async function verifyScoreFromVideo({ videoUrl }) {
  if (!OR_KEY) throw new Error("OPENROUTER_API_KEY not configured");
  const criteria = [
    "You are a skeptical fact-checker for a youth-sports highlights product. A detection pass claims there is a completed scoring play somewhere in this short clip. Your job is to try to DISPROVE it.",
    "Decide: can you CLEARLY SEE the ball enter the goal (soccer: fully across the goal line into the net) or pass down through the hoop (basketball: a made field goal or a made free throw)?",
    "Answer verified=true ONLY with that direct visual evidence. Answer verified=false if the shot misses, is saved or blocked, the ball never enters, the play is a kickoff/tip-off/restart, the celebration has no visible score before it, or the footage is too unclear to be certain. Borderline always rejects.",
    "Return ONLY a JSON object: {\"verified\": <true|false>, \"evidence\": \"<one sentence: exactly what you saw>\", \"start_s\": <clip-local seconds, a few seconds before the shot>, \"end_s\": <clip-local seconds, a few seconds after the score>, \"label\": \"<short label naming the score, e.g. 'Made basket' or 'Goal'>\", \"player\": {\"team\": \"<the scorer's side as a jersey descriptor, e.g. 'white jerseys', or null>\", \"player_number\": \"<the scorer's jersey number as a string, or null — never guess>\"}}.",
    "If verified=false, start_s and end_s may be 0. Do not include any other text.",
  ].join("\n");

  const content = [
    { type: "text", text: criteria },
    { type: "video_url", video_url: { url: videoUrl } },
  ];

  const res = await fetch("https://openrouter.ai/api/v1/chat/completions", {
    method: "POST",
    headers: {
      Authorization: `Bearer ${OR_KEY}`,
      "Content-Type": "application/json",
      "X-Title": "SidelineReel",
    },
    body: JSON.stringify({
      model: OR_JUDGE_MODEL,
      messages: [{ role: "user", content }],
      temperature: 0,
    }),
    signal: AbortSignal.timeout(55000),
  });
  if (!res.ok) throw new Error(`OpenRouter ${res.status}: ${(await res.text()).slice(0, 300)}`);
  const data = await res.json();
  const text = data.choices?.[0]?.message?.content || "{}";
  const jsonStr = text.slice(text.indexOf("{"), text.lastIndexOf("}") + 1);
  const obj = JSON.parse(jsonStr);
  return {
    verified: obj.verified === true,
    evidence: typeof obj.evidence === "string" ? obj.evidence.slice(0, 300) : "",
    start_s: typeof obj.start_s === "number" ? obj.start_s : 0,
    end_s: typeof obj.end_s === "number" ? obj.end_s : 0,
    label: typeof obj.label === "string" && obj.label.trim() ? obj.label.trim().slice(0, 80) : null,
    ...normalizePlayer(obj.player),
    usage: data.usage || null,
    model: data.model || OR_JUDGE_MODEL,
  };
}
