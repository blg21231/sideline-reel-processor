// ffmpeg access for the in-app pipeline (lib/pipeline.js).
//
// Static ffmpeg in a Node backend is a solved pattern; the only
// question is where the binary lives in each runtime:
//   1. FFMPEG_PATH env override.
//   2. The ffmpeg-static npm package's binary (local dev; also the
//      bundle if the platform traces it in).
//   3. A per-instance /tmp cache.
//   4. Downloaded once per instance from the app's own Supabase
//      Storage bucket ("_bin/ffmpeg", staged there Dec 4, 2026) into
//      /tmp — the deterministic production path, independent of
//      bundler file tracing. /tmp persists for the life of a warm
//      serverless instance, so the download happens at most once per
//      instance.

import { execFile } from "node:child_process";
import { existsSync, mkdirSync, chmodSync, writeFileSync, statSync } from "node:fs";
import { downloadObject } from "./db.js";

const TMP_BIN_DIR = "/tmp/sideline-bin";
const TMP_BIN = `${TMP_BIN_DIR}/ffmpeg`;
const STORAGE_BIN_PATH = "_bin/ffmpeg";

let resolvedPath = null;
let resolving = null;

async function downloadBinary() {
  mkdirSync(TMP_BIN_DIR, { recursive: true });
  const buf = await downloadObject(STORAGE_BIN_PATH);
  writeFileSync(TMP_BIN, buf);
  chmodSync(TMP_BIN, 0o755);
  return TMP_BIN;
}

export async function ffmpegPath() {
  if (resolvedPath && existsSync(resolvedPath)) return resolvedPath;
  if (resolving) return resolving;
  resolving = (async () => {
    const candidates = [];
    if (process.env.FFMPEG_PATH) candidates.push(process.env.FFMPEG_PATH);
    try {
      const mod = await import("ffmpeg-static");
      if (mod.default) candidates.push(mod.default);
    } catch {
      // package not present in this runtime — fall through to /tmp.
    }
    candidates.push(TMP_BIN);
    for (const c of candidates) {
      if (c && existsSync(c)) {
        try {
          chmodSync(c, 0o755);
        } catch {
          // read-only bundle path: still executable as shipped.
        }
        resolvedPath = c;
        return c;
      }
    }
    resolvedPath = await downloadBinary();
    return resolvedPath;
  })();
  try {
    return await resolving;
  } finally {
    resolving = null;
  }
}

export async function runFfmpeg(args, { timeoutMs = 55000 } = {}) {
  const bin = await ffmpegPath();
  return new Promise((resolve, reject) => {
    execFile(bin, args, { timeout: timeoutMs, maxBuffer: 16 * 1024 * 1024 }, (err, stdout, stderr) => {
      if (err) {
        err.message = `ffmpeg ${args[0] || ""} failed: ${String(stderr || err.message).slice(-400)}`;
        reject(err);
      } else {
        resolve({ stdout, stderr });
      }
    });
  });
}

// Stream-copy cut of [start, start+len] from a (possibly remote)
// master into a local file. Identical semantics to the reference
// scripts: -ss before -i (keyframe seek over HTTP range requests —
// the masters are faststart MP4s, moov first), -c copy, no re-encode.
export async function cutCopy(input, start, len, outFile, opts) {
  await runFfmpeg(
    ["-v", "error", "-y", "-ss", String(start), "-i", input, "-t", String(len), "-c", "copy", outFile],
    opts
  );
  return outFile;
}

// Extract one JPEG frame at time t from a (possibly remote) master.
export async function extractFrame(input, t, outFile, opts) {
  await runFfmpeg(
    ["-v", "error", "-y", "-ss", String(t), "-i", input, "-frames:v", "1", "-q:v", "3", outFile],
    opts
  );
  return outFile;
}

// Duration (seconds) of a remote master, parsed from ffmpeg's probe
// output (ffmpeg -i exits non-zero by design; the metadata is on
// stderr). Reads only the moov via range requests.
export async function probeDuration(input) {
  const bin = await ffmpegPath();
  const stderr = await new Promise((resolve) => {
    execFile(bin, ["-i", input], { timeout: 30000, maxBuffer: 4 * 1024 * 1024 }, (err, stdout, errStderr) => {
      resolve(String(errStderr || stdout || ""));
    });
  });
  const m = stderr.match(/Duration:\s*(\d+):(\d+):(\d+(?:\.\d+)?)/);
  if (!m) throw new Error("could not probe master duration");
  return Number(m[1]) * 3600 + Number(m[2]) * 60 + Number(m[3]);
}

// Render the JUDGING view of one spliced window: a two-panel zoom —
// the left and right halves of the court's upper band side by side,
// each panel scaled to 704px wide — so the ball at the rim occupies
// roughly twice the share of the model's view it would get from the
// full wide frame, where the rim is a handful of pixels. 24 fps, no
// audio, ultrafast. Sized DOWN in fix build #2.1 (Dec 4, 2026): at
// 854px/30fps the encode alone could run ~45s — most of a 46s
// advance slice — and when the platform killed the invocation at
// 60s the render's persist died with it, so the same zooms were
// re-rendered advance after advance and judging crawled at
// ~0.5 windows/min on the smoke job. The render is a bounded unit
// inside a serverless invocation and must finish in seconds.
export async function renderZoomComposite(input, outFile, { timeoutMs = 25000 } = {}) {
  const band = "trunc(ih*0.65/2)*2";
  const filter =
    `[0:v]crop=w=iw/2:h=${band}:x=0:y=0,fps=24,scale=704:-2[L];` +
    `[0:v]crop=w=iw/2:h=${band}:x=iw/2:y=0,fps=24,scale=704:-2[R];` +
    `[L][R]hstack=inputs=2,format=yuv420p[v]`;
  await runFfmpeg(
    [
      "-v", "error", "-y", "-i", input, "-filter_complex", filter, "-map", "[v]",
      "-c:v", "libx264", "-preset", "ultrafast", "-crf", "26", "-an",
      "-movflags", "+faststart", outFile,
    ],
    { timeoutMs }
  );
  return outFile;
}

// Extract a poster JPEG at time t, scaled to a sane width (posters
// are stored as data URLs; a full-res 1080p frame would bloat every
// payload that carries it).
export async function extractPoster(input, t, outFile, opts) {
  await runFfmpeg(
    ["-v", "error", "-y", "-ss", String(t), "-i", input, "-frames:v", "1", "-vf", "scale=640:-2", "-q:v", "4", outFile],
    opts
  );
  return outFile;
}

// Render one moment clip: re-encode (libx264) the [start, start+dur]
// span of the master into a standalone MP4 — the same render the
// reference runner produced (veryfast / crf 20 / AAC / faststart).
export async function renderClip(input, start, dur, outFile, { timeoutMs = 120000 } = {}) {
  await runFfmpeg(
    [
      "-v", "error", "-y", "-ss", String(start), "-i", input, "-t", String(dur),
      "-c:v", "libx264", "-preset", "veryfast", "-crf", "20",
      "-c:a", "aac", "-b:a", "128k", "-movflags", "+faststart", outFile,
    ],
    { timeoutMs }
  );
  return outFile;
}

// Concatenate already-rendered clip files (remote signed URLs, in
// play order) into one standalone MP4 with stream copy — the compiled
// game/player reel. Inputs are fetched by ffmpeg over HTTP range
// requests; only the output lands on local disk.
export async function concatRemote(urls, outFile, { timeoutMs = 240000 } = {}) {
  const listFile = `${outFile}.concat.txt`;
  writeFileSync(listFile, urls.map((u) => `file '${u}'`).join("\n"));
  try {
    await runFfmpeg(
      // The concat demuxer whitelists only local protocols by
      // default ('file,crypto,data'): remote clip URLs were
      // rejected with "Protocol 'https' not on whitelist" and
      // every reel render failed (Dec 4, 2026 — reproduced
      // byte-for-byte from the production error). Direct URL
      // inputs (cutCopy, zoom renders) never needed this; the
      // demuxer does.
      ["-v", "error", "-y", "-protocol_whitelist", "file,http,https,tcp,tls,crypto,data", "-f", "concat", "-safe", "0", "-i", listFile, "-c", "copy", "-movflags", "+faststart", outFile],
      { timeoutMs }
    );
  } finally {
    try {
      const { unlinkSync } = await import("node:fs");
      unlinkSync(listFile);
    } catch {}
  }
  return outFile;
}

export function fileSize(path) {
  return statSync(path).size;
}
