// Product data layer (SidelineReel v1) — PostgREST + Storage via the
// service-role key, which lives ONLY in this backend's env. Ownership is
// enforced in lib/product.js on every call (user_id checked against the
// verified JWT subject), and the tables ALSO carry RLS policies so direct
// PostgREST access with a user JWT is isolated the same way.

const BASE = process.env.SUPABASE_URL;
const KEY = process.env.SUPABASE_SERVICE_ROLE_KEY;
export const BUCKET = "game-videos";

export function supabaseConfigured() {
  return Boolean(BASE && KEY);
}

async function rest(table, query, opts = {}) {
  const res = await fetch(`${BASE}/rest/v1/${table}?${query}`, {
    headers: {
      apikey: KEY,
      Authorization: `Bearer ${KEY}`,
      "Accept-Profile": "sideline",
      "Content-Profile": "sideline",
      "Content-Type": "application/json",
      Prefer: "return=representation",
    },
    cache: "no-store",
    signal: AbortSignal.timeout(20000),
    ...opts,
  });
  if (!res.ok) throw new Error(`Supabase ${table} ${res.status}: ${(await res.text()).slice(0, 300)}`);
  return res.status === 204 ? null : res.json();
}

export const db = {
  insert: (table, row) => rest(table, "select=*", { method: "POST", body: JSON.stringify(row) }).then((r) => r[0]),
  list: (table, query) => rest(table, query),
  one: async (table, query) => {
    const rows = await rest(table, query);
    return rows && rows[0] ? rows[0] : null;
  },
  update: async (table, query, patch) => {
    const rows = await rest(table, query, { method: "PATCH", body: JSON.stringify(patch) });
    return rows && rows[0] ? rows[0] : null;
  },
  remove: (table, query) => rest(table, query, { method: "DELETE" }),
};

// Signed UPLOAD url: the browser PUTs the file straight to Storage with
// this token — the video bytes never pass through this backend.
export async function createSignedUpload(path) {
  const res = await fetch(`${BASE}/storage/v1/object/upload/sign/${BUCKET}/${path}`, {
    method: "POST",
    headers: { apikey: KEY, Authorization: `Bearer ${KEY}`, "Content-Type": "application/json" },
    body: JSON.stringify({}),
    signal: AbortSignal.timeout(15000),
  });
  if (!res.ok) throw new Error(`storage sign-upload ${res.status}: ${(await res.text()).slice(0, 200)}`);
  const { url } = await res.json();
  return { path, signedUrl: `${BASE}/storage/v1${url}` };
}

// Direct object upload with the service-role key (server-side writes:
// pipeline chunks, rendered reels, tooling binaries). The browser
// upload path uses signed URLs instead (createSignedUpload above).
export async function uploadObject(path, body, contentType = "application/octet-stream") {
  const res = await fetch(`${BASE}/storage/v1/object/${BUCKET}/${path}`, {
    method: "POST",
    headers: {
      apikey: KEY,
      Authorization: `Bearer ${KEY}`,
      "Content-Type": contentType,
      "x-upsert": "true",
    },
    body,
    signal: AbortSignal.timeout(120000),
  });
  if (!res.ok) throw new Error(`storage upload ${path} ${res.status}: ${(await res.text()).slice(0, 200)}`);
  return path;
}

// Direct object download with the service-role key (returns a Buffer).
export async function downloadObject(path) {
  const res = await fetch(`${BASE}/storage/v1/object/${BUCKET}/${path}`, {
    headers: { apikey: KEY, Authorization: `Bearer ${KEY}` },
    signal: AbortSignal.timeout(120000),
  });
  if (!res.ok) throw new Error(`storage download ${path} ${res.status}: ${(await res.text()).slice(0, 200)}`);
  return Buffer.from(await res.arrayBuffer());
}

export async function removeObjects(paths) {
  if (!paths.length) return;
  const res = await fetch(`${BASE}/storage/v1/object/${BUCKET}`, {
    method: "DELETE",
    headers: { apikey: KEY, Authorization: `Bearer ${KEY}`, "Content-Type": "application/json" },
    body: JSON.stringify({ prefixes: paths }),
    signal: AbortSignal.timeout(30000),
  });
  if (!res.ok) throw new Error(`storage remove ${res.status}: ${(await res.text()).slice(0, 200)}`);
}

// Signed DOWNLOAD url for playback (owner or published-reel access is
// decided by the caller in lib/product.js before this is invoked).
export async function createSignedDownload(path, expiresIn = 3600) {
  // Supabase Storage is S3-backed: a freshly uploaded object can
  // answer NoSuchKey on sign for a short read-after-write window
  // (observed repeatedly Dec 4, 2026 — the pipeline kept concluding
  // its own just-uploaded clips were "missing" and re-rendering /
  // re-splicing them in a loop). A 404 here is retried with backoff
  // before it is believed; other errors throw immediately.
  let lastErr = null;
  for (let attempt = 0; attempt < 4; attempt++) {
    if (attempt > 0) await new Promise((r) => setTimeout(r, attempt === 1 ? 1500 : 4000));
    const res = await fetch(`${BASE}/storage/v1/object/sign/${BUCKET}/${path}`, {
      method: "POST",
      headers: { apikey: KEY, Authorization: `Bearer ${KEY}`, "Content-Type": "application/json" },
      body: JSON.stringify({ expiresIn }),
      signal: AbortSignal.timeout(15000),
    });
    if (res.ok) {
      const { signedURL } = await res.json();
      return `${BASE}/storage/v1${signedURL}`;
    }
    const body = (await res.text()).slice(0, 200);
    lastErr = new Error(`storage sign-download ${res.status}: ${body}`);
    if (!/404|not_found|NoSuchKey/.test(body)) throw lastErr;
  }
  throw lastErr;
}

// LIST one page of object names under a storage prefix (names are
// relative to the prefix). The bucket's own index: ONE call answers
// existence for a whole folder — the adoption sweep in
// lib/pipeline.js uses it instead of per-object sign checks, whose
// 404-retry backoff (above, built for just-uploaded clips) costs
// ~12s per missing object and made the sweep the slowest stage in
// the pipeline (349 windows ≈ 8 min, Dec 7, 2026). Callers paginate
// with limit/offset until a short page comes back.
export async function listStorageObjects(prefix, { limit = 1000, offset = 0 } = {}) {
  const res = await fetch(`${BASE}/storage/v1/object/list/${BUCKET}`, {
    method: "POST",
    headers: { apikey: KEY, Authorization: `Bearer ${KEY}`, "Content-Type": "application/json" },
    body: JSON.stringify({ prefix, limit, offset }),
    signal: AbortSignal.timeout(20000),
  });
  if (!res.ok) throw new Error(`storage list ${res.status}: ${(await res.text()).slice(0, 200)}`);
  const rows = await res.json();
  return Array.isArray(rows) ? rows.map((r) => r.name).filter(Boolean) : [];
}
