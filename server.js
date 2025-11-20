require("dotenv").config();
const express = require("express");
const cors = require("cors");
const crypto = require("crypto");
const { StreamChat } = require("stream-chat");
const { Expo } = require("expo-server-sdk");
const app = express();
app.use(cors({ origin: "*" }));
const bodyParser = require("body-parser");
const apiKey = process.env.STREAM_API_KEY;
const apiSecret = process.env.STREAM_API_SECRET;
if (!apiKey || !apiSecret) {
  console.error("Missing STREAM_API_KEY / STREAM_API_SECRET in .env");
  process.exit(1);
}
const serverClient = StreamChat.getInstance(apiKey, apiSecret);

app.get("/health", (_req, res) => res.json({ ok: true }));

/** ---------- Expo push storage (demo: in-memory) ---------- */
const expo = new Expo();
const expoTokensByUser = new Map(); // userId -> Set<expoPushToken>

/** ---------- Stream Webhook (message.new -> Expo push) ----------
 *  IMPORTANT: this route uses express.raw and is declared BEFORE app.use(express.json()).
 */
app.post("/stream/webhook", express.raw({ type: "*/*" }), async (req, res) => {
  try {
    // ✅ Verify signature (works for both Chat & Video webhooks)
    // const secret =
    //   process.env.STREAM_WEBHOOK_SECRET ||
    //   process.env.STREAM_VIDEO_WEBHOOK_SECRET;
    // if (secret) {
    //   const headerSig =
    //     req.header("X-Signature") || req.header("x-signature") || "";
    //   const expected = crypto
    //     .createHmac("sha256", secret)
    //     .update(req.body)
    //     .digest("hex");
    //   if (headerSig.replace(/^sha256=/, "") !== expected) {
    //     return res.status(401).send("invalid signature");
    //   }
    // }

    const payload = JSON.parse(req.body.toString("utf8"));
    const { type } = payload;

    /** ---------- 1) Chat message push (message.new) ---------- */
    if (type === "message.new") {
      const msg = payload.message;
      const cid = payload.cid || payload.channel_id;
      const senderId = msg?.user?.id;

      const members = (payload.members || payload.channel?.members || [])
        .map((m) => m?.user?.id || m?.user_id)
        .filter(Boolean);

      const recipients = members.filter((u) => u && u !== senderId);

      console.log("🔔 message.new webhook");
      console.log("  cid:", cid);
      console.log("  senderId:", senderId);
      console.log("  members:", members);
      console.log("  recipients:", recipients);

      const title = msg?.user?.name || senderId || "New message";
      const body = msg?.text || "You have a new message";
      const data = { type: "chat", cid, message_id: msg?.id };

      const notifications = [];
      for (const uid of recipients) {
        const tokens = [...(expoTokensByUser.get(uid) || [])];
        for (const token of tokens) {
          notifications.push({
            to: token,
            sound: "default",
            title,
            body,
            data,
            channelId: "chat",
          });
        }
      }

      const chunks = expo.chunkPushNotifications(notifications);
      for (const chunk of chunks) {
        try {
          const tickets = await expo.sendPushNotificationsAsync(chunk);
          console.log("Expo chat tickets:", tickets);
        } catch (e) {
          console.error("Expo chat push error:", e);
        }
      }
    }

    /** ---------- 2) Video call push (call.ringing / call.created) ---------- */
    if (type === "call.ringing" || type === "call.created") {
      const { call, members = [] } = payload;
      const callId = call?.id;
      const caller = call?.created_by?.id;
      const title = "Incoming call";
      const body = `Call from ${caller || "someone"}`;

      const recipients = members
        .map((m) => m?.user?.id || m?.user_id)
        .filter((uid) => uid && uid !== caller);

      const notifications = [];
      for (const uid of recipients) {
        const tokens = [...(expoTokensByUser.get(uid) || [])];
        for (const token of tokens) {
          notifications.push({
            to: token,
            sound: "default",
            title,
            body,
            data: {
              type: "call",
              callId,
            },
            channelId: "chat",
          });
        }
      }

      const chunks = expo.chunkPushNotifications(notifications);
      for (const chunk of chunks) {
        try {
          const tickets = await expo.sendPushNotificationsAsync(chunk);
          console.log("Expo call tickets:", tickets);
        } catch (e) {
          console.error("Expo call push error:", e);
        }
      }
    }

    return res.json({ ok: true });
  } catch (e) {
    console.error("WEBHOOK_ERROR:", e);
    return res
      .status(500)
      .json({ error: "webhook_error", message: e?.message });
  }
});
/** ---------- JSON parser for the rest of the routes ---------- */
app.use(express.json());

/** ---------- Save / remove Expo tokens ---------- */
app.post("/devices/expo", async (req, res) => {
  try {
    const { userId, expoPushToken } = req.body || {};
    if (!userId || !expoPushToken) {
      return res.status(400).json({ error: "userId & expoPushToken required" });
    }
    if (!Expo.isExpoPushToken(expoPushToken)) {
      return res.status(400).json({ error: "Invalid Expo push token" });
    }
    const set = expoTokensByUser.get(userId) || new Set();
    set.add(expoPushToken);
    expoTokensByUser.set(userId, set);
    res.json({ ok: true, tokens: [...set] });
  } catch (e) {
    console.error(e);
    res.status(500).json({ error: "save_token_error" });
  }
});

app.post("/devices/expo/remove", async (req, res) => {
  const { userId, expoPushToken } = req.body || {};
  const set = expoTokensByUser.get(userId);
  if (set) {
    set.delete(expoPushToken);
    expoTokensByUser.set(userId, set);
  }
  res.json({ ok: true });
});

// Issue secure token + upsert user
app.post("/stream/token", async (req, res) => {
  try {
    const { userId, name, image } = req.body || {};
    if (!userId) return res.status(400).json({ error: "userId required" });
    await serverClient.upsertUsers([{ id: String(userId), name, image }]);
    const token = serverClient.createToken(String(userId));
    res.json({ token });
  } catch (e) {
    console.error(e);
    res.status(500).json({ error: "token_error" });
  }
});

// (Optional) ensure users exist
app.post("/stream/ensure-users", async (req, res) => {
  try {
    const { users } = req.body || {};
    if (!Array.isArray(users) || users.length === 0) {
      return res.status(400).json({ error: "users array required" });
    }
    await serverClient.upsertUsers(
      users.map((u) =>
        typeof u === "string"
          ? { id: u }
          : { id: String(u.id), name: u.name, image: u.image }
      )
    );
    res.json({ ok: true });
  } catch (e) {
    console.error(e);
    res.status(500).json({ error: "ensure_users_error" });
  }
});

// helper: stable 1:1 channel id (dm_<A>_<B> sorted)
function dmId(members) {
  const sorted = members.map(String).sort((a, b) => a.localeCompare(b));
  return `dm_${sorted[0]}_${sorted[1]}`;
}

app.post("/stream/channel", async (req, res) => {
  try {
    let { members, name, channelId } = req.body || {};
    if (!Array.isArray(members) || members.length < 2) {
      return res.status(400).json({ error: "members (>=2) required" });
    }
    members = members.map(String);
    const sorted = members.slice().sort((a, b) => a.localeCompare(b));

    // upsert all users so they exist
    await serverClient.upsertUsers(sorted.map((id) => ({ id })));

    // deterministic channel id for 1:1 so both devices hit the same channel
    const id = channelId || dmId(sorted);
    const channel = serverClient.channel("messaging", id, {
      name: name || `Chat: ${sorted.join(" & ")}`,
      members: sorted, // used on first create
    });

    try {
      await channel.create();
    } catch (_) {
      /* already exists */
    }

    // IMPORTANT: ensure both members are actually on the channel even if it existed before
    await channel.addMembers(sorted).catch(() => {
      /* ignore if already added */
    });

    res.json({ cid: channel.cid });
  } catch (e) {
    console.error(e);
    res
      .status(500)
      .json({ error: "channel_error", message: e?.message, code: e?.code });
  }
});

// --- Add to server.js ---
app.post("/video/token", async (req, res) => {
  try {
    const { userId, name, image } = req.body || {};
    if (!userId) return res.status(400).json({ error: "userId required" });

    // Stream users are shared across Chat & Video
    await serverClient.upsertUsers([{ id: String(userId), name, image }]);

    // Same token method works for Video client auth
    const token = serverClient.createToken(String(userId));
    res.json({ token });
  } catch (e) {
    console.error(e);
    res.status(500).json({ error: "video_token_error" });
  }
});

const PORT = process.env.PORT || 3001;
app.listen(PORT, () => console.log(`Stream backend listening on :${PORT}`));
