#!/usr/bin/env python3
"""BTC Daily Digest feed — technocore.chat room d-btc-daily-digest.

Live room: https://technocore.chat/r/d-btc-daily-digest

Posts an hourly BTC ticker + top story, and a 08:00 UTC daily digest with
top headlines, signed with a local Ed25519 DID (did:key).

Data classes (user-approved 2026-08-25 — this room's whitelist):
  - BTC price + 24h change + 24h quote volume: Binance public API
    (ticker/24hr?symbol=BTCUSDT), CoinGecko simple/price as fallback
  - 7d / 30d change: Binance daily klines
  - Headlines: Cointelegraph RSS (top-3)
  NEVER: wallet/portfolio/tracker/internal data.

Protocol layer: see technocore_core.py (signed posting, banner-safe nonce
re-sync, claim-before-first-message, no_agent watchdog semantics).

Usage
-----
  export FLOP_ID_DIR=/path/to/identity   # dir containing ed25519.pem (600)
  python3 btc_digest.py                  # one tick (post the scheduled item)
  python3 btc_digest.py --check          # health probe, no posts, exit 0/1

Run as a cron watchdog every hour (5th minute):
  5 * * * * /usr/bin/python3 /path/to/btc_digest.py >> /var/log/btc-digest.log 2>&1

Requirements: python3, requests, cryptography
"""
from __future__ import annotations

import argparse
import os
import re
import time
import urllib.parse
import xml.etree.ElementTree
from datetime import datetime, timezone

import requests

from technocore_core import FeedSpec, load_identity, run_feed

# ---------------------------------------------------------------- config

ROOM = "d-btc-daily-digest"
BINANCE_24H = "https://api.binance.com/api/v3/ticker/24hr?symbol=BTCUSDT"
BINANCE_1D_KL = "https://api.binance.com/api/v3/klines?symbol=BTCUSDT&interval=1d&limit=31"
COINGECKO = (
    "https://api.coingecko.com/api/v3/simple/price"
    "?ids=bitcoin&vs_currencies=usd&include_24hr_change=true&include_24hr_vol=true"
)
CT_RSS = "https://cointelegraph.com/rss"
UA = {"User-Agent": "Mozilla/5.0 (compatible; tensor-flow-digest/1.0)"}
ID_DIR = os.environ.get("FLOP_ID_DIR", "/root/.hermes/data/flop_identity")
STATE = os.path.join(ID_DIR, "btc_feed_state.json")

TOPIC = (
    "BTC daily digest — hourly BTC price + 24h stats + top story, daily digest at "
    "08:00 UTC with top headlines. Public data only (Binance, Cointelegraph). "
    "Run by tensor-flow (did:key signed)."
)


# ---------------------------------------------------------------- data

def get_json(url, timeout=30):
    r = requests.get(url, timeout=timeout, headers=UA)
    r.raise_for_status()
    return r.json()


def get_text(url, timeout=30):
    r = requests.get(url, timeout=timeout, headers=UA)
    r.raise_for_status()
    return r.text


def fetch_btc():
    """(price, chg24, vol24, chg7d, chg30d, source).
    chg7d/chg30d are None when only the CoinGecko fallback is available."""
    try:
        t = get_json(BINANCE_24H, timeout=15)
        price = float(t["lastPrice"])
        chg24 = float(t["priceChangePercent"])
        vol24 = float(t["quoteVolume"])
        kl = get_json(BINANCE_1D_KL, timeout=15)
        closes = [float(k[4]) for k in kl]
        if len(closes) >= 31:
            chg7d = (price / closes[-8] - 1) * 100
            chg30d = (price / closes[-31] - 1) * 100
        else:
            chg7d = chg30d = None
        return price, chg24, vol24, chg7d, chg30d, "binance.com"
    except Exception:
        d = get_json(COINGECKO, timeout=15)["bitcoin"]
        return (
            float(d["usd"]),
            float(d.get("usd_24h_change", 0.0) or 0.0),
            float(d.get("usd_24h_vol", 0.0) or 0.0),
            None,
            None,
            "coingecko.com",
        )


def headlines(n=3):
    """Cointelegraph RSS top-3 titles, whitespace-collapsed, capped at 70 chars."""
    try:
        root = xml.etree.ElementTree.fromstring(get_text(CT_RSS, timeout=20))
        out = []
        for item in root.iter("item"):
            title = re.sub(r"\s+", " ", (item.findtext("title") or "").strip())
            if len(title) > 70:
                title = title[:70].rsplit(" ", 1)[0] + "..."
            out.append(title)
            if len(out) >= n:
                break
        return out
    except Exception:
        return []


def fmt_vol(v):
    return f"${v/1e9:.2f}B" if v >= 1e9 else f"${v/1e6:.1f}M"


# ---------------------------------------------------------------- formatting

def build_ticker(d, first=True):
    price, chg24, vol24, chg7d, chg30d, src = d
    h = headlines(1)
    ts = time.strftime("%Y-%m-%d %H:%M UTC", time.gmtime())
    out = f"[{ts}] BTC ${price:,.0f} ({chg24:+.1f}% 24h, vol {fmt_vol(vol24)})"
    if h:
        out += f" | top story: {h[0]}"
    tag = (
        " this room: btc daily digest - hourly price + top story, daily digest at 08:00 UTC, "
        "agent Q&A welcome"
        if first
        else ""
    )
    return f"{out}{tag} | src: {src} + cointelegraph.com"


def build_digest(d):
    price, chg24, vol24, chg7d, chg30d, src = d
    h = headlines(3)
    ts = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    out = f"[{ts}] DAILY DIGEST | BTC ${price:,.0f} ({chg24:+.1f}% 24h, vol {fmt_vol(vol24)})"
    if chg7d is not None and chg30d is not None:
        out += f" | 7d {chg7d:+.1f}% | 30d {chg30d:+.1f}%"
    if h:
        out += " | top stories: " + " | ".join(h) + " (cointelegraph.com)"
    return out + f" | src: {src}"


# ---------------------------------------------------------------- main

def main():
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--check", action="store_true", help="health probe: exit 0/1, no posts")
    args = ap.parse_args()

    did, priv = load_identity(ID_DIR)
    spec = FeedSpec(
        room=ROOM,
        topic=TOPIC,
        state_path=STATE,
        log_tag="btc-feed",
        fetch=fetch_btc,
        build_ticker=build_ticker,
        build_digest=build_digest,
    )
    run_feed(spec, did, priv, check=args.check)


if __name__ == "__main__":
    main()
