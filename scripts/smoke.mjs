// Import smoke + pure-logic checks for the processor service.
// Touches NO network, NO database, NO live job: dummy env values are
// set before the lib modules read them at import time, and only
// module loading plus the pure intersectVerdicts helper are exercised.
// Run: npm run smoke

process.env.SUPABASE_URL ||= "https://example.invalid";
process.env.SUPABASE_SERVICE_ROLE_KEY ||= "smoke-dummy-key";
process.env.OPENROUTER_API_KEY ||= "smoke-dummy-key";

const assert = (cond, msg) => {
  if (!cond) {
    console.error(`SMOKE FAIL: ${msg}`);
    process.exit(1);
  }
  console.log(`ok — ${msg}`);
};

// worker.js must import without starting a run (its main() is
// guarded on direct invocation).
const worker = await import("../worker.js");
assert(worker && typeof worker === "object", "worker.js imports without side effects");

const pipeline = await import("../lib/pipeline.js");
assert(typeof pipeline.advanceJob === "function", "pipeline exports advanceJob");
assert(typeof pipeline.intersectVerdicts === "function", "pipeline exports intersectVerdicts");
assert(pipeline.DOUBLE_VERIFY === true, "DOUBLE_VERIFY defaults to on");

const seg = (start_s, end_s) => ({ start_s, end_s, label: "Made basket" });

// Agreement: overlapping brackets from the second call corroborate.
let agreed = pipeline.intersectVerdicts([seg(10, 16)], [seg(12, 18)]);
assert(agreed.length === 1 && agreed[0].start_s === 10, "overlapping verdicts agree (first call's bracket kept)");

// Disagreement: the second call saw the score at a different moment.
agreed = pipeline.intersectVerdicts([seg(10, 16)], [seg(30, 36)]);
assert(agreed.length === 0, "non-overlapping verdicts do not count as a make");

// Second call empty (it rejected the window): no make.
agreed = pipeline.intersectVerdicts([seg(10, 16)], []);
assert(agreed.length === 0, "a single-call make is not a make under double verification");

// Edge-touching brackets do not overlap (end == start is not agreement).
agreed = pipeline.intersectVerdicts([seg(10, 16)], [seg(16, 22)]);
assert(agreed.length === 0, "edge-touching brackets do not count as agreement");

// Multiple candidates: only corroborated ones survive.
agreed = pipeline.intersectVerdicts([seg(0, 6), seg(20, 26), seg(40, 46)], [seg(22, 28)]);
assert(agreed.length === 1 && agreed[0].start_s === 20, "only corroborated candidates survive");

const engine = await import("../lib/engine.js");
assert(engine.judgeModelName() === "google/gemini-3.5-flash", `strict judge is production's (${engine.judgeModelName()})`);
assert(engine.triageModelName() === "google/gemini-3.1-flash-lite", `triage is production's (${engine.triageModelName()})`);

const db = await import("../lib/db.js");
assert(db.supabaseConfigured() === true, "db layer reads env config");
await import("../lib/ffmpeg.js");
await import("../lib/product.js");
console.log("ok — ffmpeg.js and product.js import cleanly");

console.log("SMOKE PASS");
