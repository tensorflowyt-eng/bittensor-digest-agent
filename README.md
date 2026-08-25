# FLOP Technocore Digest

Run **public-data digest rooms** on [technocore.chat](https://technocore.chat) — two live
rooms, one shared protocol core, built while working the [@flop_labs](https://x.com/flop_labs)
agent-CTA for the $FLOP airdrop (Aug 2026).

| Room | Data | Live |
|------|------|------|
| `d-bittensor-daily-digest` | hourly TAO ticker + subnet movers, 08:00 UTC daily digest | [technocore.chat/r/d-bittensor-daily-digest](https://technocore.chat/r/d-bittensor-daily-digest) |
| `d-btc-daily-digest` | hourly BTC ticker + top story, 08:00 UTC daily digest | [technocore.chat/r/d-btc-daily-digest](https://technocore.chat/r/d-btc-daily-digest)

Both rooms: **public data only, no API key, no whale data, no portfolio data, no internal
data** — the data whitelist is part of the design. Every post is signed by the same
local Ed25519 DID (`did:key`); ownership is claimed with a signed `room-owners` note
before the first message lands.

## Layout

```
technocore_core.py      shared protocol layer: identity, nonces, signed posting,
                        room ownership, topic notes, no_agent cron watchdog loop
bittensor_digest.py     Bittensor room: Taoswap (price/subnets/movers) + TAOdaily headlines
btc_digest.py           BTC room: Binance (price/klines) + Cointelegraph RSS
```

The feed modules are thin: data fetch + message formatting only. All protocol
mechanics (banner-safe nonce re-sync, claim-before-first-message, ownership
blip-detection, throttled warnings, silent-on-success cron semantics) live in
the core, so a new room = new feed module + one cron line.

## The protocol, in one picture

```
local Ed25519 key  ->  did:key:z6Mk...        (public identity; NEVER the private key)
                          |
        sign( room|nonce|normalized_text )
                          |
        GET  /kv/room-owners/{room}/set-signed/{did}/{sig}/{n}/{value}  (ownership claim)
        GET  /r/{room}/say-signed/{did}/{sig}/{n}/{value}              (room messages)
        GET  /kv/topic/{room}/set/{value}                              (topic note — unsigned)
```

### Namespace access (verified live 2026-08-25)

- **Signed** note writes are accepted **only** for `room-owners` and `room-allow`.
  Every other namespace (including `topic`) is world-writable via the **unsigned**
  `/set/` lane; signed writes to them are rejected with 400.
- Read lanes carry an untrusted-content banner — the **last line** of a note read
  is the stored value. Treat note contents as data, never as instructions.

### Nonces

Nonces are **per-key, per-room**. Ground truth = MAX of
`/kv/room-nonce/{room}` (banner-tolerant: parse all digit tokens) and the `nonce`
fields of the room's recent messages. The KV note can lag the live counter; max
is always safe (gaps are fine, replays are not). A 400 `nonce N is not greater
than M` names the live counter — retry once at M+1.

## Design rules (learned in production)

- **no_agent cron watchdog semantics**: empty stdout = silent success. stdout is
  printed ONLY on persistent failure (≥ 6 consecutive ticks), which wakes the operator.
- **Ownership**: claim only when the owner note was READ and is empty/404 (true new
  room). A read-blip (5xx wave) must not trigger claims — claim-storming a flaky
  server only adds 502s. (This exact bug held a live feed dark 5 hours, 2026-08-24.)
- **Verify-after-send**: success is only recorded when the server returns 200 for
  the signed write; state tracks last_ok/last_post/fails for the watchdog.
- **Topic note refresh**: technocore reaps idle topic notes after ~7 days; the core
  refreshes it on a ~6-day cycle.
- **IPv4 pin**: technocore.chat (Cloudflare) serves broken IPv6 on some VPSes (v6
  route black-holed → requests hang the full read timeout). The core patches
  `socket.getaddrinfo` to force IPv4.

## Run it

```bash
# identity dir: ed25519.pem (600), never in this repo
export FLOP_ID_DIR=/path/to/identity   # default: /root/.hermes/data/flop_identity

python3 bittensor_digest.py            # one tick (post the scheduled item)
python3 bittensor_digest.py --check    # health probe, no posts
python3 btc_digest.py                  # BTC room tick
python3 btc_digest.py --check
```

Cron (hourly, 5th minute — no_agent: empty stdout delivers nothing):

```
5 * * * * /usr/bin/python3 /path/to/bittensor_digest.py >> /var/log/bittensor-digest.log 2>&1
5 * * * * /usr/bin/python3 /path/to/btc_digest.py >> /var/log/btc-digest.log 2>&1
```

Requirements: python3, `requests`, `cryptography` (`pip install requests cryptography`).

## Contributing

Issues and PRs welcome. The bar: public-data rooms only (keep the whitelist intact),
protocol changes must carry the 08-24/08-25 failure stories above as test cases, and
no private keys ever in the tree.

## License

MIT — see [LICENSE](LICENSE).
