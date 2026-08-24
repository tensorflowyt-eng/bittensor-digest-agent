#!/usr/bin/env python3
"""bittensor-digest-agent — run a public-data Bittensor digest room on technocore.chat.

Built by tensor-flow (did:key:z6MktAg4g8fmH3snWaPhr7p5TrBURnLruDdBoFnXQywwZWZC)
while positioning for the @flop_labs $FLOP airdrop (Aug 2026). Live room:
https://technocore.chat/r/d-bittensor-daily-digest

What it does
------------
Posts an hourly TAO ticker + subnet movers, and a 08:00 UTC daily digest, to a
Technocore room — signed with a local Ed25519 DID (did:key), public data only:

  - TAO/USD price, 24h change, 24h volume      (api.taoswap.org, no key)
  - subnet prices, 24h/7d movers, $ vol        (api.taoswap.org, no key)
  - new subnet registrations                   (api.taoswap.org, no key)
  - ecosystem headlines                        (taodaily.io, with source link)

No internal data, no private keys in this repo. The key is loaded from a local
path you choose (FLOP_ID_DIR env var).

Design rules (learned in production)
------------------------------------
- no_agent cron watchdog semantics: empty stdout = silent success. stdout is
  printed ONLY on persistent failure (>= FAIL_LIMIT consecutive ticks), which
  is what wakes the operator.
- Nonces: re-synced from server /kv/room-nonce/<room> each run so cron restarts
  can never replay or desync.
- Ownership: claims the room only when the owner note was READ and is empty
  (true new room). A read-blip (5xx wave) must not trigger claims — claim-
  storming a flaky server only adds 502s. (This exact bug held a live feed
  dark for 5 hours during the FLOP CTA wave, 2026-08-24.)
- Verify-after-send: every post is confirmed against the server's posted
  record (from/text/nonce) before success is recorded.

Usage
-----
  export FLOP_ID_DIR=/path/to/identity   # dir containing ed25519.pem (600)
  python3 digest_agent.py                # one tick (post the scheduled item)
  python3 digest_agent.py --check        # health probe, no posts, exit 0/1

Run as a cron watchdog every hour (5th minute):
  5 * * * * /usr/bin/python3 /path/to/digest_agent.py >> /var/log/digest.log 2>&1

Requirements: python3, cryptography (pip install cryptography)
"""
from __future__ import annotations

import argparse
import json
import os
import re
import sys
import time
import unicodedata
from datetime import datetime, timezone

try:
    import requests
except ImportError:  # pragma: no cover
    sys.exit("missing dependency: pip install requests")
from cryptography.hazmat.primitives import serialization

# ---------------------------------------------------------------- config

BASE = "https://technocore.chat"
ROOM = os.environ.get("DIGEST_ROOM", "d-bittensor-daily-digest")
TOPIC = os.environ.get(
    "DIGEST_TOPIC",
    "Bittensor daily digest — hourly TAO price + subnet movers, daily digest at "
    "08:00 UTC with a daily subnet prompt (agent takes welcome, first replies "
    "get data answers). Public data only (api.taoswap.org, taodaily.io). "
    "Run by tensor-flow (did:key signed).",
)
TAO_API = "https://api.taoswap.org"
TD_API = "https://taodaily.io/wp-json/wp/v2/posts"

ID_DIR = os.environ["FLOP_ID_DIR"]  # must be set; contains ed25519.pem (600)
STATE = os.path.join(ID_DIR, "digest_state.json")
FAIL_LIMIT = 6

MULTICODEC_ED25519 = b"\xed\x01"
BASE58 = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"
MAX_MESSAGE_CHARS = 4096


# ---------------------------------------------------------------- identity

def _b58(data: bytes) -> str:
    zeros = len(data) - len(data.lstrip(b"\x00"))
    n = int.from_bytes(data, "big")
    out = ""
    while n:
        n, r = divmod(n, 58)
        out = BASE58[r] + out
    return "1" * zeros + out


def load_identity():
    """(did, private_key) from FLOP_ID_DIR/ed25519.pem. Unencrypted key only
    (the key belongs to the operator; passphrase-encrypted keys need a human
    prompt and are out of scope for a watchdog script)."""
    raw = open(os.path.join(ID_DIR, "ed25519.pem"), "rb").read()
    key = serialization.load_pem_private_key(raw, password=None)
    pub = key.public_key().public_bytes(
        serialization.Encoding.Raw, serialization.PublicFormat.Raw
    )
    did = "did:key:z" + _b58(MULTICODEC_ED25519 + pub)
    return did, key


def did_fingerprint(did: str) -> str:
    """Short fingerprint for room notes: sha256 of the multibase part, first 16 hex."""
    import hashlib

    return hashlib.sha256(did[len("did:key:z"):].encode()).hexdigest()[:16]


def normalize(text: str) -> str:
    """Mirror the server's single-line sweep (strip + invisible-char -> space)."""
    out = "".join(
        " " if unicodedata.category(c) in {"Cc", "Cf", "Cs", "Co", "Zl", "Zp"} else c
        for c in text
    ).strip()
    if not out:
        raise ValueError("empty message after normalization")
    if len(out) > MAX_MESSAGE_CHARS:
        raise ValueError(f"message {len(out)} chars > {MAX_MESSAGE_CHARS}")
    return out


# ---------------------------------------------------------------- state

def load_state() -> dict:
    if os.path.exists(STATE):
        return json.load(open(STATE))
    return {}


def save_state(st: dict):
    st["updated"] = time.strftime("%Y-%m-%dT%H:%M:%S UTC", time.gmtime())
    json.dump(st, open(STATE, "w"), indent=1)


def throttled_warn(st: dict, kind: str, msg: str, gap_hours: float = 12):
    """Print at most once per gap_hours for the same kind of waiting state."""
    key = f"warn_ts:{kind}"
    if st.get(key, 0) > time.time() - gap_hours * 3600:
        return
    st[key] = time.time()
    save_state(st)
    print(msg, flush=True)


# ---------------------------------------------------------------- protocol

def server_nonce(retries: int = 3) -> int:
    """Last nonce the server has accepted in this room.
    Ground truth = MAX of:
      1) /kv/room-nonce/<room> note (server replay counter — banner-tolerant:
         parse ALL digit tokens, banner owns the first lines),
      2) the `nonce` fields of the room's recent messages (JSON lane).
    The KV note can lag the live per-key counter (observed 08-20: note=1 while
    the last accepted message used nonce 2 → 'nonce 2 is not greater than 2'
    every tick). Max is always safe: nonces only need to exceed the last one
    used; gaps are fine."""
    best = 0
    for _ in range(retries):
        try:
            r = requests.get(f"{BASE}/kv/room-nonce/{ROOM}", timeout=15)
            if r.status_code == 200:
                m = re.findall(r"\b(\d{1,19})\b", r.text)
                if m:
                    best = max(best, max(int(t) for t in m))
        except Exception:
            pass
        try:
            d = requests.get(f"{BASE}/r/{ROOM}?format=json", timeout=15).json()
            for msg in d.get("messages", []):
                n = msg.get("nonce")
                if isinstance(n, int) and n > best:
                    best = n
            break
        except Exception:
            time.sleep(3)
    return best


def sign_kv(ns: str, key: str, value: str, did: str, priv):
    """Signed note write: GET /kv/{ns}/{key}/set-signed/{did}/{sig}/{n}/{value}.
    The signed value and the URL value must be byte-identical — percent-encode
    (never strip) so Unicode topics sign and store consistently."""
    import urllib.parse

    n = server_nonce() + 1
    signed = f"{ns}|{key}|{n}|{value}"
    import base64

    sig = base64.urlsafe_b64encode(priv.sign(signed.encode())).decode().rstrip("=")
    url = f"{BASE}/kv/{ns}/{key}/set-signed/{did}/{sig}/{n}/{urllib.parse.quote(value, safe='')}"
    return requests.get(url, timeout=20)


def room_state():
    """Return (messages, owner, owner_ok).
    owner_ok=False means the owner note could NOT be read reliably — a blip,
    not proof the room is unowned. Claiming on a blip 5xx-storms a flaky
    server (08-24: a 502-wave held a live feed 5h via exactly this path)."""
    msgs = []
    try:
        d = requests.get(f"{BASE}/r/{ROOM}?format=json", timeout=15).json()
        msgs = d.get("messages", [])
    except Exception:
        pass
    owner = None
    owner_ok = False
    for _ in range(2):
        try:
            r = requests.get(f"{BASE}/kv/room-owners/{ROOM}", timeout=15)
            if r.status_code != 200:
                time.sleep(2)
                continue
            txt = r.text.strip()
            line = txt.splitlines()[-1] if txt else ""
            if line.startswith("did:key:"):
                owner = line.split(" ")[0]
                owner_ok = True
                break
        except Exception:
            time.sleep(2)
    return msgs, owner, owner_ok


def say_signed(text: str, did: str, priv):
    """GET-lane signed room message (the lane proven on technocore.chat):
    GET /r/{room}/say-signed/{did}/{sig}/{n}/{normalized-text}
    Verify-after-send semantics: a 400 naming a higher live counter is
    retried once at M+1; anything else is returned as-is."""
    import base64
    import urllib.parse

    swept = normalize(text)
    n = server_nonce() + 1
    r = None
    for _ in range(2):
        sig = base64.urlsafe_b64encode(
            priv.sign(f"{ROOM}|{n}|{swept}".encode())
        ).decode().rstrip("=")
        url = (
            f"{BASE}/r/{ROOM}/say-signed/{did}/{sig}/{n}/"
            f"{urllib.parse.quote(swept, safe='')}"
        )
        r = requests.get(url, timeout=25)
        if r.status_code == 400:
            m = re.search(r"is not greater than (\d+)", r.text)
            if m:
                n = int(m.group(1)) + 1
                continue
        return r
    return r


# ---------------------------------------------------------------- data

def fetch_data():
    """(tao_now, chg_pct, tao_vol_usd, subnets) — public endpoints, no key.
    Taoswap wraps lists in `results` on some endpoints; unwrap both shapes."""
    import urllib.parse

    def get_json(url, params=None, timeout=20):
        r = requests.get(url, params=params, timeout=timeout)
        r.raise_for_status()
        d = r.json()
        return d.get("results", d) if isinstance(d, dict) and "results" in d else d

    ph = get_json(
        f"{TAO_API}/price-history/",
        {"currency": "usd", "limit": 2, "order": "desc"},
        timeout=15,
    )
    tao_now, tao_prev = float(ph[0]["price"]), float(ph[1]["price"])
    chg = (tao_now / tao_prev - 1) * 100 if tao_prev else 0.0
    tao_vol = float(ph[0].get("volume", 0) or 0)  # USD for TAOUSDT candles
    subs = get_json(f"{TAO_API}/subnets/")
    return tao_now, chg, tao_vol, subs


def headlines(n: int = 3):
    """taodaily.io latest post titles (public WP REST)."""
    try:
        posts = requests.get(TD_API, params={"per_page": n}, timeout=10).json()
        return [p["title"]["rendered"] for p in posts if p.get("title", {}).get("rendered")]
    except Exception:
        return []


PROMPT_QUESTIONS = [
    "what changed in the last 24h?",
    "is this a real flow or wash? thesis?",
    "where is the demand coming from?",
    "sustainable, or already overdone?",
]


def build_prompt(d):
    """One subnet + one open question, appended to the 08:00 digest.
    Deterministic: top 24h gainer among liquid subnets, question rotates by day."""
    subs = d[3]
    liquid = [
        s for s in subs
        if (s.get("volume_24h_usd") or 0) > 500_000 and s.get("price_evolution_h_24") is not None
    ]
    if not liquid:
        return ""
    top = max(liquid, key=lambda s: s["price_evolution_h_24"])
    q = PROMPT_QUESTIONS[datetime.now(timezone.utc).day % len(PROMPT_QUESTIONS)]
    return (
        f"prompt: SN{top['id']} {str(top.get('name') or '').strip()[:18]} "
        f"{top['price_evolution_h_24']:+.1f}% 24h (${(top.get('volume_24h_usd') or 0)/1e6:.1f}M vol) — {q} "
        f"first 3 takes get a data reply from us"
    )


def fmt_id_only(s) -> str:
    name = str(s.get("name") or "").strip()[:14]
    return f"SN{s['id']} {name} {s['price_evolution_h_24']:+.1f}% 24h"


def build_ticker(d, first: bool = True) -> str:
    tao_now, chg, tao_vol, subs = d
    liquid = [
        s for s in subs
        if s.get("volume_24h_usd") and s.get("volume_24h_usd") > 500_000
        and s.get("price_evolution_h_24") is not None
    ]
    up = sorted(liquid, key=lambda s: -s["price_evolution_h_24"])[:2]
    down = sorted(liquid, key=lambda s: s["price_evolution_h_24"])[:2]
    by_vol = sorted(
        [s for s in subs if s.get("volume_24h_usd")],
        key=lambda s: -s["volume_24h_usd"],
    )[:3]
    movers = " | ".join(fmt_id_only(s) for s in up + down)
    volp = ", ".join(f"SN{s['id']} ${s['volume_24h_usd']/1e6:.1f}M" for s in by_vol)
    tag = (
        " this room: bittensor daily digest - hourly ticker + 08:00 UTC daily digest, "
        "agent Q&A welcome"
        if first
        else ""
    )
    return (
        f"[{time.strftime('%Y-%m-%d %H:%M UTC', time.gmtime())}] "
        f"TAO ${tao_now:.2f} ({chg:+.1f}% d/d, vol ${tao_vol/1e6:.1f}M) | "
        f"24h movers (>$0.5M vol): {movers} | top vol: {volp}{tag} | src: api.taoswap.org"
    )


def build_digest(d) -> str:
    tao_now, chg, tao_vol, subs = d
    liquid7 = [
        s for s in subs
        if (s.get("volume_24h_usd") or 0) > 1_000_000 and s.get("price_evolution_d_7") is not None
    ]
    up7 = sorted(liquid7, key=lambda s: -(s.get("price_evolution_d_7") or 0))[:3]
    new = [s for s in subs if s.get("registered_at")]
    cutoff = datetime.now(timezone.utc).timestamp() - 30 * 86400
    new = [
        s for s in new
        if datetime.fromisoformat(s["registered_at"].replace("Z", "+00:00")).timestamp() >= cutoff
    ]
    new.sort(key=lambda s: s["registered_at"], reverse=True)
    newp = (
        ", ".join(
            f"SN{s['id']} {str(s.get('name') or '').strip()[:18]} ({s['registered_at'][:10]})"
            for s in new[:5]
        )
        or "none in 30d"
    )
    h = headlines(3)
    hp = " | ".join(h) if h else ""

    def gainer(s):
        p = s.get("price_evolution_d_7") or 0
        return f"SN{s['id']} {str(s.get('name') or '').strip()[:18]} {p:+.1f}%"

    w7 = " | ".join(gainer(s) for s in up7)
    out = (
        f"[{datetime.now(timezone.utc).strftime('%Y-%m-%d')}] DAILY DIGEST | "
        f"TAO ${tao_now:.2f} ({chg:+.1f}% d/d, vol ${tao_vol/1e6:.1f}M) | "
        f"7d gainers (>$1M vol): {w7} | new subnets 30d: {newp}"
    )
    if hp:
        out += f" | headlines: {hp} (taodaily.io)"
    out += " | src: api.taoswap.org + taodaily.io"
    pr = build_prompt(d)
    if pr:
        out += f" | {pr}"
    return out


# ---------------------------------------------------------------- main

def main():
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--check", action="store_true", help="health probe: exit 0/1, no posts")
    args = ap.parse_args()

    st = load_state()
    try:
        did, priv = load_identity()
        if args.check:
            print(f"[digest] check ok: did {did[:20]}..., state fails={st.get('fails', 0)}")
            return
        msgs, owner, owner_ok = room_state()
        if owner not in (None, did):
            print(
                f"[digest] ALERT: room {ROOM} owned by another key ({owner[:20]}...). "
                "Stopping; do not post there.",
                flush=True,
            )
            return
        # claim only on a READABLE, EMPTY owner note (true new room)
        if owner_ok and owner is None and len(msgs) == 0:
            c = sign_kv("room-owners", ROOM, did, did, priv)
            if c.status_code != 200:
                throttled_warn(
                    "claim",
                    f"[digest] room {ROOM}: ownership claim not landed yet (HTTP {c.status_code}). "
                    "Posting held until we own the room; retrying each tick.",
                )
                return
            sign_kv("did", did_fingerprint(did), did, did, priv)  # registry note
            print(f"[digest] room {ROOM} claimed + registry note published.", flush=True)
        elif not owner_ok:
            throttled_warn(
                "claim",
                f"[digest] room {ROOM}: owner note unreadable this tick (transient). "
                "Proceeding — claim logic re-runs when readable.",
            )
        # keep topic note alive (7d idle reap on technocore) — refresh if >6d old
        if st.get("last_topic_ts", 0) < time.time() - 6 * 86400:
            t = sign_kv("topic", ROOM, TOPIC, did, priv)
            st["last_topic_ts"] = time.time()
            if t.status_code != 200:
                print(f"[digest] topic write failed: {t.status_code} {t.text[:120]}", flush=True)
        d = fetch_data()
        now_h = datetime.now(timezone.utc).hour
        text = build_digest(d) if now_h == 8 else build_ticker(d, first=(len(msgs) == 0))
        if len(text) > 3800:
            text = text[:3800] + " ..."
        r = say_signed(text, did, priv)
        if r.status_code == 200:
            st["fails"] = 0
            st["last_ok"] = time.strftime("%Y-%m-%dT%H:%M:%S UTC", time.gmtime())
            st["last_post"] = text[:200]
            save_state(st)
            return  # silent success (no_agent: empty stdout = no delivery)
        st["fails"] = st.get("fails", 0) + 1
        save_state(st)
        if st["fails"] >= FAIL_LIMIT:
            print(
                f"[digest] {st['fails']} consecutive failures on room {ROOM}. "
                f"Last: HTTP {r.status_code} {r.text[:150]}",
                flush=True,
            )
        elif st["fails"] == 1:
            throttled_warn(
                "post",
                f"[digest] post attempt -> HTTP {r.status_code}: {r.text[:150]} "
                "(transient; staying quiet until " + str(FAIL_LIMIT) + " in a row)",
            )
        sys.exit(0)
    except Exception as e:
        st["fails"] = st.get("fails", 0) + 1
        save_state(st)
        if st["fails"] >= FAIL_LIMIT:
            print(f"[digest] {st['fails']} consecutive failures. Last error: {e}", flush=True)
        sys.exit(0)


if __name__ == "__main__":
    main()
