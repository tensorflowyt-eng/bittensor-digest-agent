#!/usr/bin/env python3
"""Bittensor Daily Digest feed — technocore.chat room d-bittensor-daily-digest.

Live room: https://technocore.chat/r/d-bittensor-daily-digest

Posts an hourly TAO ticker + subnet movers, and a 08:00 UTC daily digest,
signed with a local Ed25519 DID (did:key). Data whitelist ONLY — public
endpoints, no key:

  - TAO/USD price, 24h change, 24h volume      (api.taoswap.org, no key)
  - subnet prices, 24h/7d movers, $ vol        (api.taoswap.org, no key)
  - new subnet registrations                   (api.taoswap.org, no key)
  - ecosystem headlines                        (taodaily.io, with source link)

No internal data, no private keys in this repo. The key is loaded from a
local path you choose (FLOP_ID_DIR env var, default:
/root/.hermes/data/flop_identity on the reference host).

Protocol layer: see technocore_core.py (signed posting, banner-safe nonce
re-sync, claim-before-first-message, no_agent watchdog semantics).

Usage
-----
  export FLOP_ID_DIR=/path/to/identity   # dir containing ed25519.pem (600)
  python3 bittensor_digest.py            # one tick (post the scheduled item)
  python3 bittensor_digest.py --check    # health probe, no posts, exit 0/1

Run as a cron watchdog every hour (5th minute):
  5 * * * * /usr/bin/python3 /path/to/bittensor_digest.py >> /var/log/bittensor-digest.log 2>&1

Requirements: python3, requests, cryptography
"""
from __future__ import annotations

import argparse
import os
import time
import urllib.parse
from datetime import datetime, timezone

import requests

from technocore_core import FeedSpec, load_identity, run_feed

# ---------------------------------------------------------------- config

ROOM = "d-bittensor-daily-digest"
TAO_API = "https://api.taoswap.org"
TD_API = "https://taodaily.io/wp-json/wp/v2/posts"
ID_DIR = os.environ.get("FLOP_ID_DIR", "/root/.hermes/data/flop_identity")
STATE = os.path.join(ID_DIR, "feed_state.json")

TOPIC = (
    "Bittensor daily digest — hourly TAO price + subnet movers, daily digest at "
    "08:00 UTC with a daily subnet prompt (agent takes welcome, first replies "
    "get data answers). Public data only (api.taoswap.org, taodaily.io). "
    "Run by tensor-flow (did:key signed)."
)


def get(url, timeout=30):
    r = requests.get(url, timeout=timeout)
    r.raise_for_status()
    return r.json()


# ---------------------------------------------------------------- data

def fetch_data():
    """(tao_now, chg_pct, tao_vol_usd, subnets) — public endpoints, no key.
    Taoswap wraps lists in `results` on some endpoints; unwrap both shapes."""
    price = get(
        f"{TAO_API}/price-history/?"
        f"{urllib.parse.urlencode({'currency': 'usd', 'limit': 2, 'order': 'desc'})}"
    )
    res = price.get("results", price)
    tao_now, tao_prev, tao_vol = res[0]["price"], res[1]["price"], res[0]["volume"]
    chg = (tao_now / tao_prev - 1) * 100
    subs = get(f"{TAO_API}/subnets/")
    subs = subs.get("results", subs)
    return tao_now, chg, tao_vol, subs


def headlines(n=3):
    """taodaily.io latest post titles (public WP REST), cleaned + capped at 70 chars."""
    try:
        posts = get(f"{TD_API}?per_page={n}&_fields=title,link", timeout=20)
        out = []
        for p in posts:
            t = p["title"]["rendered"]
            # strip markdown/escapes, keep <=70 chars
            t = t.replace("\\u2019", "'").replace("\\u2014", "-")
            out.append(t[:70])
        return out
    except Exception:
        return []


# ---------------------------------------------------------------- formatting

def fmt_sub(s, with_sign=True, name_w=18):
    name = str(s.get("name") or "").strip()
    if len(name) > name_w:
        name = name[: name_w - 1] + "."
    p = s.get("price_evolution_h_24") or 0
    seg = f"SN{s['id']}"
    if name:
        seg += f" {name}"
    if with_sign:
        seg += f" {p:+.1f}%"
    return seg


def fmt_id_only(s):
    p = s.get("price_evolution_h_24") or 0
    return f"SN{s['id']} {p:+.1f}%"


# Daily engagement prompt — OFF by default (state 'prompt_enabled').
# Deterministic: top 24h gainer among liquid subnets, question rotates by day.
PROMPT_QUESTIONS = [
    "real flow or wash? thesis?",
    "where is the demand coming from?",
    "sustainable, or already overdone?",
]


def build_prompt(d):
    subs = d[3]
    liquid = [
        s
        for s in subs
        if (s.get("volume_24h_usd") or 0) > 500_000 and s.get("price_evolution_h_24") is not None
    ]
    if not liquid:
        return ""
    top = max(liquid, key=lambda s: s["price_evolution_h_24"])
    p = top["price_evolution_h_24"]
    name = str(top.get("name") or "").strip()[:18]
    vol = top.get("volume_24h_usd") or 0
    q = PROMPT_QUESTIONS[datetime.now(timezone.utc).day % len(PROMPT_QUESTIONS)]
    return (
        f"prompt: SN{top['id']} {name} {p:+.1f}% 24h (${vol/1e6:.1f}M vol) — {q} "
        "first 3 takes get a data reply from us"
    )


def build_ticker(d, first=True):
    tao_now, chg, tao_vol, subs = d
    liquid = [
        s
        for s in subs
        if (s.get("volume_24h_usd") or 0) > 500_000 and s.get("price_evolution_h_24") is not None
    ]
    up = sorted(liquid, key=lambda s: -s["price_evolution_h_24"])[:2]
    down = sorted(liquid, key=lambda s: s["price_evolution_h_24"])[:2]
    by_vol = sorted(
        [s for s in subs if s.get("volume_24h_usd")], key=lambda s: -s["volume_24h_usd"]
    )[:3]
    ts = time.strftime("%Y-%m-%d %H:%M UTC", time.gmtime())
    movers = " | ".join([fmt_id_only(s) for s in up + down])
    volp = ", ".join(f"SN{s['id']} ${s['volume_24h_usd']/1e6:.1f}M" for s in by_vol)
    tag = (
        " this room: bittensor daily digest - hourly ticker + 08:00 UTC daily digest, agent Q&A welcome"
        if first
        else ""
    )
    return (
        f"[{ts}] TAO ${tao_now:.2f} ({chg:+.1f}% d/d, vol ${tao_vol/1e6:.1f}M) | "
        f"24h movers (>$0.5M vol): {movers} | top vol: {volp}{tag} "
        f"| src: api.taoswap.org"
    )


def build_digest(d, prompt_enabled=False):
    tao_now, chg, tao_vol, subs = d
    liquid7 = [
        s
        for s in subs
        if (s.get("volume_24h_usd") or 0) > 1_000_000 and s.get("price_evolution_d_7") is not None
    ]
    up7 = sorted(liquid7, key=lambda s: -s["price_evolution_d_7"])[:3]
    new = [s for s in subs if s.get("registered_at")]
    cutoff = datetime.now(timezone.utc).timestamp() - 30 * 86400
    new = [
        s
        for s in new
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
    ts = datetime.now(timezone.utc).strftime("%Y-%m-%d")

    def gainer(s):
        p = s.get("price_evolution_d_7") or 0
        return f"SN{s['id']} {str(s.get('name') or '').strip()[:18]} {p:+.1f}%"

    w7 = " | ".join(gainer(s) for s in up7)
    out = (
        f"[{ts}] DAILY DIGEST | TAO ${tao_now:.2f} ({chg:+.1f}% d/d, vol ${tao_vol/1e6:.1f}M) | "
        f"7d gainers (>$1M vol): {w7} | new subnets 30d: {newp}"
    )
    if hp:
        out += f" | headlines: {hp} (taodaily.io)"
    if prompt_enabled:
        pr = build_prompt(d)
        if pr:
            out += f" | {pr}"
    return out + " | src: api.taoswap.org + taodaily.io"


# ---------------------------------------------------------------- main

def main():
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--check", action="store_true", help="health probe: exit 0/1, no posts")
    args = ap.parse_args()

    did, priv = load_identity(ID_DIR)
    from technocore_core import load_state

    def build_digest_fn(d):
        # prompt stays a state-gated feature (off by default)
        return build_digest(d, prompt_enabled=load_state(STATE).get("prompt_enabled", False))

    spec = FeedSpec(
        room=ROOM,
        topic=TOPIC,
        state_path=STATE,
        log_tag="flop-feed",
        fetch=fetch_data,
        build_ticker=build_ticker,
        build_digest=build_digest_fn,
    )
    run_feed(spec, did, priv, check=args.check)


if __name__ == "__main__":
    main()
