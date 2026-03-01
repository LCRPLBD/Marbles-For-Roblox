const express = require("express");
const WebSocket = require("ws");
const https = require("https");
const http = require("http");

const app = express();
app.use(express.json());

let pendingPlayers = [];
let connectedPlayers = new Set();
let isConnected = false;
let currentPlatform = null;
let currentChannel = null;

// ----------------------------------------------------------------
// KEEP ALIVE (prevents Render free tier from sleeping)
// ----------------------------------------------------------------

const RENDER_URL = process.env.RENDER_EXTERNAL_URL;
if (RENDER_URL) {
  setInterval(() => {
    https.get(RENDER_URL + "/status", () => {}).on("error", () => {});
  }, 4 * 60 * 1000); // ping self every 4 minutes
}

// ----------------------------------------------------------------
// UTILITY
// ----------------------------------------------------------------

function fetchUrl(url, options = {}) {
  return new Promise((resolve, reject) => {
    const lib = url.startsWith("https") ? https : http;
    const urlObj = new URL(url);
    const reqOptions = {
      hostname: urlObj.hostname,
      port: urlObj.port || (url.startsWith("https") ? 443 : 80),
      path: urlObj.pathname + urlObj.search,
      method: options.method || "GET",
      headers: options.headers || {},
    };
    const req = lib.request(reqOptions, (res) => {
      let data = "";
      res.on("data", (chunk) => (data += chunk));
      res.on("end", () => resolve({ status: res.statusCode, body: data }));
    });
    req.on("error", reject);
    if (options.body) req.write(options.body);
    req.end();
  });
}

// ----------------------------------------------------------------
// TWITCH (Anonymous IRC — no API key needed)
// ----------------------------------------------------------------

let twitchWs = null;

function connectTwitch(channelName) {
  if (twitchWs) {
    twitchWs.terminate();
    twitchWs = null;
  }

  console.log(`[Twitch] Connecting to #${channelName}...`);
  twitchWs = new WebSocket("wss://irc-ws.chat.twitch.tv:443");

  twitchWs.on("open", () => {
    twitchWs.send("CAP REQ :twitch.tv/tags twitch.tv/commands");
    twitchWs.send("NICK justinfan" + Math.floor(Math.random() * 99999));
    twitchWs.send(`JOIN #${channelName.toLowerCase()}`);
    console.log(`[Twitch] Joined #${channelName}`);
    isConnected = true;
    currentPlatform = "twitch";
    currentChannel = channelName;
  });

  twitchWs.on("message", (raw) => {
    const msg = raw.toString();
    if (msg.startsWith("PING")) {
      twitchWs.send("PONG :tmi.twitch.tv");
      return;
    }
    const match = msg.match(/^@[^ ]* :([^!]+)![^ ]+ PRIVMSG #[^ ]+ :(.+)$/m);
    if (!match) return;
    const username = match[1].trim();
    const message = match[2].trim();
    if (message.toLowerCase().startsWith("!play")) {
      handleJoin(username);
    }
  });

  twitchWs.on("close", () => {
    console.log("[Twitch] Connection closed");
    isConnected = false;
  });

  twitchWs.on("error", (err) => {
    console.error("[Twitch] Error:", err.message);
    isConnected = false;
  });
}

// ----------------------------------------------------------------
// YOUTUBE (Innertube API — no user API key needed)
// ----------------------------------------------------------------

let youtubePollInterval = null;
let ytContinuation = null;
let ytApiKey = null;
let ytClientVersion = null;

async function connectYouTube(videoId) {
  console.log(`[YouTube] Fetching page for video ${videoId}...`);

  if (youtubePollInterval) {
    clearInterval(youtubePollInterval);
    youtubePollInterval = null;
  }

  try {
    const res = await fetchUrl(`https://www.youtube.com/watch?v=${videoId}`, {
      headers: {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/120 Safari/537.36",
        "Accept-Language": "en-US,en;q=0.9",
      },
    });

    const html = res.body;

    const apiKeyMatch = html.match(/"INNERTUBE_API_KEY":"([^"]+)"/);
    if (!apiKeyMatch) {
      console.error("[YouTube] Could not find Innertube key");
      return false;
    }
    ytApiKey = apiKeyMatch[1];

    const versionMatch = html.match(/"clientVersion":"([^"]+)"/);
    ytClientVersion = versionMatch ? versionMatch[1] : "2.20240101";

    const allCont = [...html.matchAll(/"continuation":"([A-Za-z0-9_-]{50,})"/g)];
    if (allCont.length === 0) {
      console.error("[YouTube] Stream may not be live or chat disabled");
      return false;
    }
    ytContinuation = allCont[0][1];

    console.log(`[YouTube] Connected, polling chat...`);
    isConnected = true;
    currentPlatform = "youtube";
    currentChannel = videoId;

    youtubePollInterval = setInterval(() => pollYouTubeChat(), 2000);
    pollYouTubeChat();
    return true;
  } catch (err) {
    console.error("[YouTube] Error:", err.message);
    return false;
  }
}

async function pollYouTubeChat() {
  if (!ytContinuation || !ytApiKey) return;

  const body = JSON.stringify({
    context: {
      client: {
        clientName: "WEB",
        clientVersion: ytClientVersion,
        hl: "en",
        gl: "US",
      },
    },
    continuation: ytContinuation,
  });

  try {
    const res = await fetchUrl(
      `https://www.youtube.com/youtubei/v1/live_chat/get_live_chat?key=${ytApiKey}`,
      {
        method: "POST",
        headers: {
          "Content-Type": "application/json",
          "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/120 Safari/537.36",
          "Origin": "https://www.youtube.com",
          "Referer": "https://www.youtube.com/",
        },
        body,
      }
    );

    if (res.status !== 200) return;
    const data = JSON.parse(res.body);

    const cont =
      data?.continuationContents?.liveChatContinuation?.continuations?.[0]
        ?.invalidationContinuationData?.continuation ||
      data?.continuationContents?.liveChatContinuation?.continuations?.[0]
        ?.timedContinuationData?.continuation;
    if (cont) ytContinuation = cont;

    const actions = data?.continuationContents?.liveChatContinuation?.actions || [];
    for (const action of actions) {
      const item = action?.addChatItemAction?.item;
      if (!item) continue;
      const renderer = item.liveChatTextMessageRenderer || item.liveChatPaidMessageRenderer;
      if (!renderer) continue;
      const username = renderer.authorName?.simpleText;
      const message = (renderer.message?.runs || []).map((r) => r.text || "").join("").trim();
      if (username && message.toLowerCase().startsWith("!play")) {
        handleJoin(username);
      }
    }
  } catch (err) {
    // silent
  }
}

// ----------------------------------------------------------------
// JOIN HANDLER
// ----------------------------------------------------------------

function handleJoin(username) {
  if (connectedPlayers.has(username.toLowerCase())) return;
  connectedPlayers.add(username.toLowerCase());
  pendingPlayers.push(username);
  console.log(`[Join] ${username} (total: ${connectedPlayers.size})`);
}

// ----------------------------------------------------------------
// ENDPOINTS
// ----------------------------------------------------------------

app.post("/connect", async (req, res) => {
  const { url } = req.body;
  if (!url) return res.status(400).json({ error: "No URL provided" });

  if (twitchWs) { twitchWs.terminate(); twitchWs = null; }
  if (youtubePollInterval) { clearInterval(youtubePollInterval); youtubePollInterval = null; }
  pendingPlayers = [];
  connectedPlayers.clear();
  isConnected = false;

  if (url.includes("twitch.tv")) {
    const match = url.match(/twitch\.tv\/([a-zA-Z0-9_]+)/);
    if (!match) return res.status(400).json({ error: "Invalid Twitch URL" });
    connectTwitch(match[1]);
    return res.json({ success: true, platform: "twitch", channel: match[1] });
  }

  if (url.includes("youtube.com") || url.includes("youtu.be")) {
    let videoId = null;
    const watchMatch = url.match(/[?&]v=([a-zA-Z0-9_-]+)/);
    const shortMatch = url.match(/youtu\.be\/([a-zA-Z0-9_-]+)/);
    const liveMatch = url.match(/youtube\.com\/live\/([a-zA-Z0-9_-]+)/);
    videoId = (watchMatch?.[1]) || (shortMatch?.[1]) || (liveMatch?.[1]);
    if (!videoId) return res.status(400).json({ error: "Invalid YouTube URL" });
    const ok = await connectYouTube(videoId);
    if (!ok) return res.status(500).json({ error: "Could not connect. Is the stream live?" });
    return res.json({ success: true, platform: "youtube", channel: videoId });
  }

  return res.status(400).json({ error: "Must be a Twitch or YouTube link" });
});

app.get("/pending", (req, res) => {
  const players = [...pendingPlayers];
  pendingPlayers = [];
  res.json({ players, connected: isConnected, platform: currentPlatform });
});

app.post("/reset", (req, res) => {
  pendingPlayers = [];
  connectedPlayers.clear();
  console.log("[Reset] Entries cleared");
  res.json({ success: true });
});

app.get("/status", (req, res) => {
  res.json({
    connected: isConnected,
    platform: currentPlatform,
    channel: currentChannel,
    pendingCount: pendingPlayers.length,
    totalJoined: connectedPlayers.size,
  });
});

// ----------------------------------------------------------------
// START
// ----------------------------------------------------------------

const PORT = process.env.PORT || 3000;
app.listen(PORT, () => {
  console.log(`[Server] Running on port ${PORT}`);
});
