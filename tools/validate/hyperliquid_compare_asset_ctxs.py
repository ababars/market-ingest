"""Compare market.mark_price / market.open_interest (Hyperliquid) with Hyperliquid's asset_ctxs archive.

The archive (s3://hyperliquid-archive/asset_ctxs/YYYYMMDD.csv.lz4, requester-pays,
us-east-1) has one row per coin per minute: funding, open_interest (both sides,
in coins), oracle_px, mark_px, mid_px and more. The file for day D is uploaded
around 10 UTC, usually on D+1 but sometimes days later (D+4 seen in 11.2026),
and may cover only part of the day: the time range it does cover is printed, and
only that range is read from ClickHouse. It lists the main DEX only (no
`dex:COIN` names), so HIP-3 symbols are not compared.

Each archive minute (a snapshot at :00) is matched to our row nearest to it,
within 30 s. We poll once a minute, but the second of the minute is wherever
the collector's schedule started, so it changes with every restart.
Ratios are ours / archive, over every matched minute where the archive value is
positive; a missing, zero or negative value of ours enters as a ratio of 0 or
below, so it shows in p5 and the <=1 % share:
- oi: our open_interest column (half of the archive's) x 2;
- mark: mark_price; oracle: index_price; mid: extra.midPx (a minute without our
  mid is skipped: the book of a thin coin can be empty for a moment);
- funding: share of minutes where |ours - archive| <= --funding-tol. It is a
  prediction that moves every few seconds and our poll is up to 30 s from the
  archive's, so an exact match is not expected (hence the 1e-5 default).
Also shown: archive minutes without a row of ours (our gaps), matched minutes
missing oi, mark or oracle (partial), our minutes without an archive row, and
coverage: the share of archive minutes with a complete row of ours.

A coin is flagged (exit 1) when it has no rows of ours, a coin asked for by name
is not in the archive, an oi, mark or oracle median is off by more than
--max-off, coverage is below --min-coverage, or the funding match share is
below --min-funding. With --all a coin without any rows of ours is only listed
(the archive keeps delisted coins), unless no coin has rows of ours.

Needs the `aws` CLI with credentials (or --file with an already downloaded
.csv.lz4 / .csv) and the `lz4` package (pip install lz4) for .lz4 files.

    python tools/validate/hyperliquid_compare_asset_ctxs.py --date 2026-11-09 \\
        --ch 'http://172.16.0.106:8123/?user=ro'
"""

from __future__ import annotations

import argparse
import calendar
import csv
import io
import shutil
import subprocess
import sys
import time
from collections import defaultdict
from pathlib import Path

from _common import HEADER, add_ch_args, add_window_args, ch_query, ch_url, fmt, summary, ts

BUCKET = "s3://hyperliquid-archive/asset_ctxs/{d}.csv.lz4"
FOCUS = ["BTC", "ETH", "SOL", "XRP", "BNB", "DOGE", "ADA", "LINK", "AVAX", "SUI",
         "LTC", "TRX", "DOT", "NEAR", "APT", "ARB", "OP", "HYPE", "FIL", "INJ"]
METRICS = ("oi", "mark", "oracle", "mid")
REQUIRED = ("oi", "mark", "oracle")  # every listed main-DEX market has them


def fetch(day: str, cache: Path) -> Path:
    """Copy the day's archive file into the cache (an existing file is reused)."""
    dest = cache / f"{day.replace('-', '')}.csv.lz4"
    if dest.exists():
        return dest
    if not shutil.which("aws"):
        sys.exit("the `aws` CLI is not on PATH: install it, or download the file yourself "
                 "and pass it with --file")
    cache.mkdir(parents=True, exist_ok=True)
    tmp = dest.with_suffix(dest.suffix + ".part")
    r = subprocess.run(["aws", "s3", "cp", BUCKET.format(d=day.replace("-", "")), str(tmp),
                        "--request-payer", "requester", "--region", "us-east-1"])
    if r.returncode:
        tmp.unlink(missing_ok=True)
        sys.exit(f"aws s3 cp failed ({r.returncode})")
    tmp.replace(dest)
    return dest


def load_archive(path: Path) -> dict[str, dict[int, dict]]:
    """coin -> {minute (unix s) -> row}"""
    raw = path.read_bytes()
    if path.suffix == ".lz4":
        try:
            import lz4.frame
        except ImportError:
            sys.exit("the `lz4` package is needed for .lz4 files: pip install lz4 "
                     "(or pass a decompressed .csv to --file)")
        raw = lz4.frame.decompress(raw)
    out: dict[str, dict[int, dict]] = defaultdict(dict)
    for r in csv.DictReader(io.StringIO(raw.decode())):
        t = calendar.timegm(time.strptime(r["time"], "%Y-%m-%dT%H:%M:%SZ"))
        out[r["coin"]][t] = r
    return out


def load_ours(url: str, symbols: list[str] | None, t0: int, t1: int) -> dict[str, dict[int, dict]]:
    """symbol -> {minute -> our row nearest to it, within 30 s}; symbols None = the main DEX."""
    cond = (f"symbol IN ({', '.join(repr(s) for s in symbols)})" if symbols is not None
            else "position(symbol, ':') = 0")
    where = (f"exchange = 'hyperliquid' AND {cond} "
             f"AND event_time >= {ts(t0 - 30)} AND event_time < {ts(t1 + 30)}")
    near = ("intDiv(toUnixTimestamp(event_time) + 30, 60) * 60 AS m, "
            "abs(toUnixTimestamp64Milli(event_time) / 1000 - m) AS dist")
    # Rows just outside [t0, t1) are read so that their minutes are matched
    # right, then dropped by HAVING so they do not count as "no archive".
    keep = f"HAVING m >= {t0} AND m < {t1}"
    rows = ch_query(url, f"""
        SELECT symbol, m, argMin(mark_price, dist) AS mark, argMin(index_price, dist) AS oracle,
               argMin(funding_rate, dist) AS funding, argMin(mid_px, dist) AS mid
        FROM (SELECT symbol, mark_price, index_price, funding_rate,
                     JSONExtractFloat(extra, 'midPx') AS mid_px, {near}
              FROM market.mark_price WHERE {where})
        GROUP BY symbol, m {keep}""")
    oi = ch_query(url, f"""
        SELECT symbol, m, argMin(open_interest, dist) AS oi
        FROM (SELECT symbol, open_interest, {near} FROM market.open_interest WHERE {where})
        GROUP BY symbol, m {keep}""")
    out: dict[str, dict[int, dict]] = defaultdict(dict)
    for r in rows:
        out[r["symbol"]][int(r["m"])] = r
    for r in oi:
        if int(r["m"]) in out[r["symbol"]]:
            out[r["symbol"]][int(r["m"])]["oi"] = r["oi"]
        else:
            out[r["symbol"]][int(r["m"])] = r
    return out


def compare(arch: dict[int, dict], ours: dict[int, dict], tol: float) -> dict:
    ratios: dict[str, list[float]] = {m: [] for m in METRICS}
    f_ok = f_bad = gaps = partial = 0
    for t, a in arch.items():
        o = ours.get(t)
        if o is None:
            gaps += 1
            continue
        num = lambda k: float(o.get(k) or 0)  # noqa: E731 - absent in one of the tables: 0
        pairs = {"oi": (num("oi") * 2, a["open_interest"]), "mark": (num("mark"), a["mark_px"]),
                 "oracle": (num("oracle"), a["oracle_px"]), "mid": (num("mid"), a["mid_px"])}
        hole = False
        for m, (x, y) in pairs.items():
            y = float(y or 0)
            if y <= 0 or (m == "mid" and x <= 0):
                continue
            ratios[m].append(x / y)
            hole |= x <= 0
        partial += hole
        if "funding" in o:
            if abs(float(o["funding"]) - float(a["funding"])) <= tol:
                f_ok += 1
            else:
                f_bad += 1
    return {"ratios": ratios, "f_ok": f_ok, "f_bad": f_bad, "gaps": gaps, "partial": partial,
            "extra": sum(t not in arch for t in ours),
            "cover": 1 - (gaps + partial) / len(arch) if arch else 0.0}


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    add_window_args(p)
    p.add_argument("--file", type=Path, help="an already downloaded .csv.lz4 or .csv (one day)")
    p.add_argument("--symbols", nargs="+", default=FOCUS, help="main DEX coins as stored")
    p.add_argument("--all", action="store_true", help="every coin, one summary line")
    add_ch_args(p)
    p.add_argument("--cache", type=Path,
                   default=Path.home() / ".cache" / "market-ingest" / "asset_ctxs")
    p.add_argument("--funding-tol", type=float, default=1e-5,
                   help="funding counts as matching within this absolute difference (default 1e-5)")
    p.add_argument("--max-off", type=float, default=0.001,
                   help="exit 1 if an oi, mark or oracle median is further from 1 than this "
                        "(default 0.001)")
    p.add_argument("--min-coverage", type=float, default=0.99,
                   help="exit 1 if the share of archive minutes with a complete row of ours "
                        "is below this (default 0.99)")
    p.add_argument("--min-funding", type=float, default=0.8,
                   help="exit 1 if the funding match share is below this (default 0.8)")
    a = p.parse_args()
    if not a.file and not a.date:
        sys.exit("pass --date (the file is downloaded with aws) or --file")
    url = ch_url(a.ch, a.ch_cmd)
    files = [a.file] if a.file else [fetch(d, a.cache) for d in a.date]
    bad = 0
    for path in files:
        arch = load_archive(path)
        times = [t for c in arch.values() for t in c]
        t0, t1 = min(times), max(times) + 60
        mins = (t1 - t0) // 60
        fmt_t = lambda t: time.strftime("%Y-%m-%d %H:%M", time.gmtime(t))  # noqa: E731
        print(f"\n== hyperliquid asset_ctxs {path.name}: {fmt_t(t0)} - {fmt_t(t1 - 60)} UTC, "
              f"{mins} minutes ({mins / 1440 * 100:.0f}% of a day), {len(arch)} coins")
        coins = sorted(arch) if a.all else [c for c in a.symbols if c in arch]
        absent = [] if a.all else [c for c in a.symbols if c not in arch]
        for c in absent:
            print(f"{c}: not in the archive (a typo, or not listed that day)")
        if not coins:
            print("nothing compared: none of the coins asked for is in the archive")
            bad += 1
            continue
        ours = load_ours(url, None if a.all else coins, t0, t1)
        res = {c: compare(arch[c], ours.get(c, {}), a.funding_tol) for c in coins}

        flagged = list(absent)
        missing = [c for c, r in res.items() if r["gaps"] == len(arch[c])]
        for c, r in res.items():
            if c in missing:
                # With --all the archive brings delisted coins we never collected;
                # a coin asked for by name must have rows of ours.
                if not a.all:
                    flagged.append(c)
                continue
            fn = r["f_ok"] + r["f_bad"]
            # An empty ratio list means the archive itself had no positive value
            # (e.g. OI 0 all day): ours missing would have entered as 0.
            off = [m for m in REQUIRED if r["ratios"][m]
                   and abs(summary(r["ratios"][m])["median"] - 1) > a.max_off]
            low_f = fn and r["f_ok"] / fn < a.min_funding
            if off or r["cover"] < a.min_coverage or low_f:
                flagged.append(c)
        none_ours = len(missing) == len(res)
        bad += bool(flagged) or none_ours

        print("ours / archive (matched minutes)")
        print(f"{'coin':10} {'metric':6} {HEADER}")
        if a.all:
            for m in METRICS:
                pooled = [x for r in res.values() for x in r["ratios"][m]]
                print(f"{'all':10} {m:6} {fmt(summary(pooled))}")
        else:
            for c, r in res.items():
                for m in METRICS:
                    print(f"{c:10} {m:6} {fmt(summary(r['ratios'][m]))}")
        print(f"\n{'coin':10} {'funding ok':>10} {'differ':>7} {'our gaps':>9} {'partial':>8} "
              f"{'no archive':>11} {'coverage':>9}")

        def line(name: str, r: dict, n: int) -> None:
            fn = r["f_ok"] + r["f_bad"]
            share = f"{r['f_ok'] / fn * 100:9.1f}%" if fn else f"{'-':>10}"
            cover = 1 - (r["gaps"] + r["partial"]) / n if n else 0.0
            print(f"{name:10} {share} {r['f_bad']:7} {r['gaps']:9} {r['partial']:8} "
                  f"{r['extra']:11} {cover * 100:8.2f}%")

        if a.all:
            # delisted coins (no rows of ours) would only dilute the totals
            live = [c for c in res if c not in missing]
            tot = {k: sum(res[c][k] for c in live)
                   for k in ("f_ok", "f_bad", "gaps", "partial", "extra")}
            line("all", tot, sum(len(arch[c]) for c in live))
        else:
            for c, r in res.items():
                line(c, r, len(arch[c]))
        if none_ours:
            print("no rows of ours for any coin in this range: check --ch and the date")
        elif missing:
            print(f"no rows of ours at all ({len(missing)}"
                  + ("; delisted or not collected" if a.all else "") + "): " + ", ".join(missing))
        print("flagged: " + (", ".join(flagged) if flagged else "none")
              + f"  (not in the archive, no rows of ours, oi/mark/oracle median off by"
              f" > {a.max_off}, coverage < {a.min_coverage:.0%}, or funding match"
              f" < {a.min_funding:.0%})")
    print("\nour gaps: archive minutes without a row of ours; partial: matched minutes missing "
          "oi, mark or oracle; no archive: our minutes the archive lacks. HIP-3 (dex:COIN) "
          "is not in the archive.")
    sys.exit(1 if bad else 0)


if __name__ == "__main__":
    main()
