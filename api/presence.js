const ONLINE_KEY = "baosong:online";
const PV_KEY = "baosong:pv";
const UV_KEY = "baosong:uv";
const ONLINE_WINDOW_MS = 45 * 1000;

function getRedisConfig() {
  const url = process.env.KV_REST_API_URL || process.env.UPSTASH_REDIS_REST_URL || "";
  const token = process.env.KV_REST_API_TOKEN || process.env.UPSTASH_REDIS_REST_TOKEN || "";
  if (!url || !token) return null;
  return { url: url.replace(/\/+$/, ""), token };
}

function sanitizeId(raw) {
  if (typeof raw !== "string") return "";
  return raw.replace(/[^a-zA-Z0-9_-]/g, "").slice(0, 64);
}

async function readBody(req) {
  if (req.body && typeof req.body === "object") return req.body;
  if (typeof req.body === "string") {
    try {
      return JSON.parse(req.body);
    } catch {
      return {};
    }
  }
  const chunks = [];
  for await (const chunk of req) {
    chunks.push(typeof chunk === "string" ? Buffer.from(chunk) : chunk);
  }
  const text = Buffer.concat(chunks).toString("utf8").trim();
  if (!text) return {};
  try {
    return JSON.parse(text);
  } catch {
    return {};
  }
}

async function runPipeline(config, commands) {
  const resp = await fetch(`${config.url}/pipeline`, {
    method: "POST",
    headers: {
      Authorization: `Bearer ${config.token}`,
      "Content-Type": "application/json",
    },
    body: JSON.stringify(commands),
  });
  if (!resp.ok) {
    throw new Error(`Upstash REST error: ${resp.status}`);
  }
  const data = await resp.json();
  if (!Array.isArray(data)) {
    throw new Error("Unexpected Upstash pipeline response");
  }
  return data;
}

module.exports = async function handler(req, res) {
  res.setHeader("Cache-Control", "no-store, max-age=0");
  res.setHeader("Content-Type", "application/json; charset=utf-8");

  if (req.method === "OPTIONS") {
    res.status(204).end();
    return;
  }

  const config = getRedisConfig();
  if (!config) {
    res.status(200).json({ configured: false, online: null, pv: null, uv: null });
    return;
  }

  if (req.method !== "GET" && req.method !== "POST") {
    res.status(405).json({ error: "Method Not Allowed" });
    return;
  }

  try {
    const now = Date.now();
    const cutoff = now - ONLINE_WINDOW_MS;
    const commands = [["ZREMRANGEBYSCORE", ONLINE_KEY, "-inf", cutoff]];

    if (req.method === "POST") {
      const body = await readBody(req);
      const action = typeof body.action === "string" ? body.action : "ping";
      const sid = sanitizeId(body.sid);
      const vid = sanitizeId(body.vid);

      if (action === "leave") {
        if (sid) commands.push(["ZREM", ONLINE_KEY, sid]);
      } else {
        if (sid) commands.push(["ZADD", ONLINE_KEY, now, sid]);
        if (action === "enter") {
          commands.push(["INCR", PV_KEY]);
          if (vid) commands.push(["PFADD", UV_KEY, vid]);
        }
      }
    }

    const cardIdx = commands.length;
    commands.push(["ZCARD", ONLINE_KEY]);
    const pvIdx = commands.length;
    commands.push(["GET", PV_KEY]);
    const uvIdx = commands.length;
    commands.push(["PFCOUNT", UV_KEY]);

    const results = await runPipeline(config, commands);
    const online = Number(results[cardIdx]?.result ?? 0) || 0;
    const pv = Number(results[pvIdx]?.result ?? 0) || 0;
    const uv = Number(results[uvIdx]?.result ?? 0) || 0;

    res.status(200).json({
      configured: true,
      online,
      pv,
      uv,
      updatedAt: now,
    });
  } catch (err) {
    res.status(500).json({
      configured: true,
      error: "presence_unavailable",
      detail: err instanceof Error ? err.message : "unknown error",
    });
  }
};
