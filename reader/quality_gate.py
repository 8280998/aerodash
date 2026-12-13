#!/usr/bin/env python3
"""Data quality gate v2 for the hourly Aero dashboard pipeline.

Runs after the adapter and before deployment. Compares this run's new
feeds (dist/data/pools.json, dist/data/lp.json) against the previous
live feeds (fetched from aerodash.xyz at job start into prev/) and
against reader health metrics taken from the raw reader output.

v2 changes (after production run #6, 2026-10-25, exposed two v1
defects: a legitimate feed shrink caused by an adapter caliber change
-- dust rule sunk into the feed, absurd-fee cap 10x -> 2x -- was
misjudged as a read failure and rolled back; and a prev "lp feed" that
was actually the site's HTML fallback page for a missing path was
restored over a healthy new lp.json):

- Baseline validity: a previous feed only counts as a baseline when it
  parses as JSON, holds a pools list, and carries a generated_at.
  Anything else (missing file, HTML fallback page, truncated write)
  means NO baseline: it never participates in comparisons and is NEVER
  used for restore. pools and lp baselines are judged and restored
  independently.
- Shrink judgement is caliber-agnostic: the primary universe metric is
  the RAW reader output (pool_count + gauged count from chain_stats /
  records), compared against the previous run's raw counts, which the
  gate fetches best-effort from the live status.json (its own previous
  output). Raw universe shrink > 30% vs that baseline is a hard
  failure. The feed-count shrink alone is no longer a hard failure:
  > 50% shrink is hard only when accompanied by another health anomaly
  (gauge losses, anchor anomaly, low Coinbase coverage, LP drift);
  an isolated shrink with everything else green is a warning that
  names a suspected caliber/filter change, and the new feed deploys.

Hard failures (the run is DEGRADED; each affected feed is restored
from its own valid baseline when one exists -- the raw-universe
failure incriminates both feeds -- the deploy still happens, and
status.json records deployed=false):
- the new pools or lp feed is missing, unparsable, or empty;
- the anchor pool AERO/USDC (Base, Basic Volatile) is missing from the
  new pools feed, or its stake_apr / allocation drifted > 50% versus
  the previous (valid) pools baseline;
- raw pool universe shrank > 30% versus the previous run's raw count;
- pools feed shrank > 50% AND at least one companion health anomaly;
- Coinbase price anchors WETH or USDC are still missing after the
  reader's transient retries, or the Coinbase priced-symbol count
  fell by at least 5 versus the previous status (2026-12-13: three
  transient Coinbase failures in two days, worst 183 -> 150 symbols
  with WETH/USDC missing and the voting feed 201 -> 120; both feeds
  are suspect and restored).

Soft warnings (deploy proceeds with the new data, deployed=true):
- isolated pools feed shrink > 20% with all other checks green
  (suspected caliber/filter change);
- gaugeStates read losses > 0 (counted from the raw records' errors:
  the reader appends "gaugeStates failed: ..." per affected pool);
- Coinbase priced-symbol coverage < 130 (raw coinbase_symbols_priced);
- LP feed pool count drifted > 30% versus the previous valid lp feed;
- a previous feed file exists but is not a valid baseline;
- v15 price gate activity: token prices corrected to their spot
  consensus, or pools flagged price_unverified (the adapter excludes
  those from both feeds) -- informational, never a hard failure;
- any lines passed via --warnings-file (the workflow's archive step
  writes "history archive failed: ..." lines there).

Always writes status.json with the page contract:
{generated_at, deployed, hard_failures, warnings, feed_pools,
 prev_feed_pools, lp_pools, gauge_losses, coinbase_symbols,
 raw_pools, raw_gauged, prev_raw_pools,
 price_tokens_corrected, price_tokens_unverified,
 price_pools_unverified, sugar_candidates, sugar_matched,
 sugar_missing}
(v2/v15/v20 only append fields; missing values are null; existing
field names/order are contractual). The sugar_* fields (v20) echo
the reader's LpSugar coverage summary over wall-candidate pools;
missing pools' fees count as 0 in the wall caliber, so any missing
count is surfaced as a warning.

--caliber-reset (v20): a one-run operator waiver for the FIRST run
of a deliberate caliber change. The anchor pool's stake_apr drift
check degrades to a warning (the APR definition itself changed, so
drift is the change working as intended and the baseline resets);
anchor missing and anchor allocation drift stay hard failures, as
does every other check. Never pass this from the hourly cron. feed_pools / lp_pools are THIS run's
produced counts (before any restore); prev_feed_pools is the live
feed count fetched at job start (null when no valid baseline).

Exit code is 0 on every handled path: the gate communicates through
status.json and the restored files, never by failing the job.

Run: python quality_gate.py --pools dist/data/pools.json
     --lp dist/data/lp.json --prev-dir prev --raw raw_pools.json
     --status-out dist/data/status.json [--warnings-file FILE]
     [--prev-status-url URL] [--prev-status-file FILE]
"""
import argparse
import json
import os
import shutil
import sys
import urllib.request
from datetime import datetime, timezone

try:
    import requests
except Exception:  # the pipeline venv ships requests; guard anyway
    requests = None

ANCHOR = {"pair": "AERO/USDC", "chain": "Base", "type": "Basic Volatile"}
ANCHOR_DRIFT_MAX = 0.50
LP_DRIFT_MAX = 0.30
COINBASE_MIN = 130
COINBASE_CRITICAL = ("WETH", "USDC")
COINBASE_DROP_HARD = 5      # priced-symbol fall vs previous status
SHRINK_MIN_PREV = 50        # feed-shrink comparisons need a real baseline
SHRINK_WARN_RATIO = 0.80    # feed < 80% of prev -> shrink warning
SHRINK_HARD_RATIO = 0.50    # feed < 50% of prev + anomaly -> hard failure
RAW_SHRINK_MAX = 0.30       # raw universe shrink > 30% -> hard failure
DEFAULT_PREV_STATUS_URL = "https://aerodash.xyz/data/status.json"


def load_feed(path):
    """-> (doc, pools, error). pools is None when unparsable; an empty
    list is returned as-is (parsed but empty is a distinct failure)."""
    if not path or not os.path.exists(path):
        return None, None, "missing"
    try:
        with open(path) as f:
            doc = json.load(f)
    except Exception as e:
        return None, None, f"unparsable ({e.__class__.__name__})"
    if not isinstance(doc, dict) or not isinstance(doc.get("pools"), list):
        return None, None, "no pools list"
    return doc, doc["pools"], None


def load_baseline(path):
    """Previous-feed baseline: stricter than load_feed. A file only
    counts as a baseline when it parses, holds a pools list, AND
    carries a non-empty generated_at. -> (pools, error); pools is None
    when the file is missing or not a valid baseline."""
    if not path or not os.path.exists(path):
        return None, "missing"
    doc, pools, err = load_feed(path)
    if err:
        return None, err
    gen = doc.get("generated_at")
    if not isinstance(gen, str) or not gen:
        return None, "no generated_at"
    return pools, None


def find_anchor(pools):
    if not pools:
        return None
    for r in pools:
        if (r.get("pair") == ANCHOR["pair"]
                and r.get("chain") == ANCHOR["chain"]
                and r.get("type") == ANCHOR["type"]):
            return r
    return None


def rel_drift(new, old):
    """Relative change |new-old|/|old|; None when not computable."""
    if new is None or old is None or old == 0:
        return None
    return abs(new - old) / abs(old)


def raw_health(raw_path):
    """-> (gauge_losses, coinbase_symbols, raw_pools, raw_gauged,
    pg_corrected, pg_unverified_tokens, pg_unverified_pools,
    sugar_candidates, sugar_matched, sugar_missing,
    coinbase_symbol_names, error).
    Reads the raw reader output: gauge losses = records carrying a
    'gaugeStates failed' error; coinbase_symbols = top-level
    coinbase_symbols_priced; raw_pools = top-level pool_count
    (fallback: record count / chain_stats pools_found sum);
    raw_gauged = records with a gauge, from chain_stats / records;
    pg_* = the v15 price gate's top-level summary (absent on
    pre-v15 raw output -> None); sugar_* = the v20 LpSugar coverage
    summary (absent on pre-v20 raw output -> None)."""
    if not raw_path or not os.path.exists(raw_path):
        return (None, None, None, None, None, None, None, None, None,
                None, None, "missing")
    try:
        with open(raw_path) as f:
            raw = json.load(f)
    except Exception as e:
        return (None, None, None, None, None, None, None, None, None,
                None, None, f"unparsable ({e.__class__.__name__})")
    records = raw.get("pools")
    losses = 0
    gauged = 0
    if isinstance(records, list):
        for r in records:
            if r.get("gauge"):
                gauged += 1
            for e in r.get("errors") or []:
                if isinstance(e, str) and e.startswith("gaugeStates failed"):
                    losses += 1
                    break
    else:
        records = None
    cs = raw.get("coinbase_symbols_priced")
    if isinstance(cs, list):
        cs = len(cs)
    if not isinstance(cs, int):
        cs = None
    raw_pools = raw.get("pool_count")
    if not isinstance(raw_pools, int):
        if records is not None:
            raw_pools = len(records)
        else:
            stats = raw.get("chain_stats") or {}
            total = sum(v.get("pools_found", 0) for v in stats.values()
                        if isinstance(v, dict))
            raw_pools = total or None
    if records is None:
        gauged = None
    pg = raw.get("price_gate")
    if isinstance(pg, dict):
        pg_corrected = pg.get("tokens_corrected")
        pg_unv_tokens = pg.get("tokens_unverified")
        pg_unv_pools = pg.get("pools_unverified")
    else:
        pg_corrected = pg_unv_tokens = pg_unv_pools = None
    sg = raw.get("sugar")
    if isinstance(sg, dict):
        sg_candidates = sg.get("candidates")
        sg_matched = sg.get("matched")
        sg_missing = sg.get("missing")
    else:
        sg_candidates = sg_matched = sg_missing = None
    names = raw.get("coinbase_symbol_names")
    if isinstance(names, list):
        cb_names = {x for x in names if isinstance(x, str) and x}
    elif records is not None:
        # Pre-2026-12-13 raw output has no explicit name list; derive
        # the anchors actually seeded from Coinbase in pool records.
        cb_names = set()
        for r in records:
            via = r.get("price_via") or {}
            for side in ("0", "1"):
                if via.get("token" + side) == "coinbase":
                    sym = r.get("symbol" + side)
                    if isinstance(sym, str) and sym:
                        cb_names.add(sym)
    else:
        cb_names = None
    return (losses, cs, raw_pools, gauged, pg_corrected, pg_unv_tokens,
            pg_unv_pools, sg_candidates, sg_matched, sg_missing,
            cb_names, None)


def load_prev_status(url, local_file):
    """Previous run's status, best-effort: the local status fetched at
    job start when valid, else the live status.json the gate itself
    wrote last run. -> dict or None."""
    if local_file:
        try:
            with open(local_file) as f:
                doc = json.load(f)
            if isinstance(doc, dict) and doc:
                return doc
        except Exception:
            pass
    if url:
        try:
            # requests first: plain urllib reads from aerodash.xyz are
            # truncated mid-body on the hosted runner VM, which used to
            # silently drop this baseline (fix formalised 2026-11-04).
            if requests is not None:
                with requests.get(
                        url,
                        headers={"User-Agent": "aerodash-quality-gate/2"},
                        timeout=20) as resp:
                    resp.raise_for_status()
                    doc = resp.json()
            else:
                req = urllib.request.Request(
                    url, headers={"User-Agent": "aerodash-quality-gate/2"})
                with urllib.request.urlopen(req, timeout=20) as resp:
                    doc = json.loads(resp.read().decode("utf-8"))
            if isinstance(doc, dict) and doc:
                return doc
        except Exception:
            return None
    return None


def fetch_prev_raw_pools(url, local_file):
    """Previous run's raw pool count from its status. -> int or None."""
    doc = load_prev_status(url, local_file)
    if isinstance(doc, dict):
        v = doc.get("raw_pools")
        if isinstance(v, int) and v > 0:
            return v
    return None


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--pools", required=True, help="new pools feed path")
    ap.add_argument("--lp", required=True, help="new lp feed path")
    ap.add_argument("--prev-dir", default="prev",
                    help="dir holding previous live pools.json / lp.json")
    ap.add_argument("--raw", default=None, help="raw reader output path")
    ap.add_argument("--status-out", required=True)
    ap.add_argument("--warnings-file", default=None,
                    help="optional file; each non-empty line is a warning")
    ap.add_argument("--prev-status-url", default=DEFAULT_PREV_STATUS_URL,
                    help="live status.json URL for the raw baseline")
    ap.add_argument("--prev-status-file", default=None,
                    help="read the previous status from this local file "
                         "instead of the URL (tests / debugging)")
    ap.add_argument("--caliber-reset", action="store_true",
                    help="one-run waiver for the first run of a "
                         "deliberate caliber change: anchor stake_apr "
                         "drift becomes a warning instead of a hard "
                         "failure (see module docstring); never use "
                         "from the hourly cron")
    args = ap.parse_args()

    hard, warnings = [], []
    # Per-feed failure attribution drives independent restore.
    pools_failed = False
    lp_failed = False

    if args.warnings_file and os.path.exists(args.warnings_file):
        with open(args.warnings_file) as f:
            for line in f:
                line = line.strip()
                if line:
                    warnings.append(line)

    # --- new feeds: parse/empty stays a hard failure, per feed ---
    new_doc, new_pools, perr = load_feed(args.pools)
    if perr:
        hard.append(f"pools feed {perr}")
        pools_failed = True
    elif not new_pools:
        hard.append("pools feed empty")
        pools_failed = True
    new_lp_doc, new_lp, lerr = load_feed(args.lp)
    if lerr:
        hard.append(f"lp feed {lerr}")
        lp_failed = True
    elif not new_lp:
        hard.append("lp feed empty")
        lp_failed = True

    # --- previous feeds: valid-baseline gate (v2 core fix) ---
    prev_pools_path = os.path.join(args.prev_dir, "pools.json")
    prev_lp_path = os.path.join(args.prev_dir, "lp.json")
    prev_pools, prev_pools_err = load_baseline(prev_pools_path)
    prev_lp, prev_lp_err = load_baseline(prev_lp_path)
    if prev_pools is None and prev_pools_err != "missing":
        warnings.append(f"previous pools feed is not a valid baseline "
                        f"({prev_pools_err}); baseline checks and restore "
                        f"for pools disabled this run")
    if prev_lp is None and prev_lp_err != "missing":
        warnings.append(f"previous lp feed is not a valid baseline "
                        f"({prev_lp_err}); baseline checks and restore "
                        f"for lp disabled this run")

    feed_pools = len(new_pools) if new_pools is not None else None
    prev_feed_pools = len(prev_pools) if prev_pools is not None else None
    lp_pools = len(new_lp) if new_lp is not None else None
    prev_lp_pools = len(prev_lp) if prev_lp is not None else None

    # --- raw reader health + universe ---
    (gauge_losses, coinbase_symbols, raw_pools, raw_gauged,
     pg_corrected, pg_unverified_tokens, pg_unverified_pools,
     sugar_candidates, sugar_matched, sugar_missing,
     coinbase_symbol_names, rerr) = raw_health(args.raw)
    if rerr:
        warnings.append(f"raw reader output {rerr}; gauge/coinbase/raw "
                        f"checks skipped")
    if sugar_missing:
        warnings.append(f"LpSugar coverage: {sugar_missing} of "
                        f"{sugar_candidates} wall-candidate pools "
                        f"unmatched; their fees count as 0 in the "
                        f"wall rewards caliber")
    if gauge_losses:
        warnings.append(f"gaugeStates read losses: {gauge_losses} pools")
    if pg_corrected:
        warnings.append(f"price gate: {pg_corrected} token price(s) "
                        f"corrected to pool-spot consensus")
    if pg_unverified_pools:
        warnings.append(f"price gate: {pg_unverified_tokens} token(s) "
                        f"price-unverified; {pg_unverified_pools} "
                        f"pool(s) flagged and excluded by the adapter")
    coinbase_low = (coinbase_symbols is not None
                    and coinbase_symbols < COINBASE_MIN)
    if coinbase_low:
        warnings.append(f"coinbase priced symbols low: "
                        f"{coinbase_symbols} (< {COINBASE_MIN})")

    prev_status = load_prev_status(args.prev_status_url,
                                   args.prev_status_file) or {}
    prev_raw_pools = prev_status.get("raw_pools")
    if not isinstance(prev_raw_pools, int) or prev_raw_pools <= 0:
        prev_raw_pools = None
    prev_coinbase_symbols = prev_status.get("coinbase_symbols")
    if (not isinstance(prev_coinbase_symbols, int)
            or prev_coinbase_symbols <= 0):
        prev_coinbase_symbols = None

    # Coinbase anchors/coverage: a transient price-source failure can
    # leave the raw universe intact while silently removing the trust
    # anchors from hundreds of pools. Both feeds use those prices, so
    # either failure restores both from their valid baselines.
    coinbase_failed = False
    coinbase_critical_missing = []
    if coinbase_symbol_names is not None:
        coinbase_critical_missing = [
            sym for sym in COINBASE_CRITICAL
            if sym not in coinbase_symbol_names]
        if coinbase_critical_missing:
            hard.append("coinbase critical symbols missing after "
                        "retries: "
                        + ", ".join(coinbase_critical_missing))
            coinbase_failed = True
    if (coinbase_symbols is not None and prev_coinbase_symbols
            and prev_coinbase_symbols - coinbase_symbols
            >= COINBASE_DROP_HARD):
        hard.append(f"coinbase priced symbols fell: "
                    f"{prev_coinbase_symbols} -> {coinbase_symbols} "
                    f"({prev_coinbase_symbols - coinbase_symbols} "
                    f"symbols, >= {COINBASE_DROP_HARD})")
        coinbase_failed = True
    raw_failed = False
    if (raw_pools is not None and prev_raw_pools
            and raw_pools < (1 - RAW_SHRINK_MAX) * prev_raw_pools):
        hard.append(f"raw pool universe shrank: {raw_pools} < 70% of "
                    f"previous raw {prev_raw_pools} "
                    f"({(1 - raw_pools / prev_raw_pools):.0%} drop)")
        raw_failed = True

    # --- anchor: missing / drift stay hard failures (pools feed) ---
    anchor_new = find_anchor(new_pools)
    anchor_anomaly = False
    if new_pools and anchor_new is None:
        hard.append("anchor pool AERO/USDC (Base, Basic Volatile) "
                    "missing from pools feed")
        pools_failed = True
        anchor_anomaly = True
    anchor_prev = find_anchor(prev_pools)
    if anchor_new is not None and anchor_prev is not None:
        for field in ("stake_apr", "allocation"):
            d = rel_drift(anchor_new.get(field), anchor_prev.get(field))
            if d is not None and d > ANCHOR_DRIFT_MAX:
                if field == "stake_apr" and args.caliber_reset:
                    warnings.append(
                        f"anchor stake_apr drifted {d:.0%} vs "
                        f"previous feed -- waived under "
                        f"--caliber-reset (first run of a deliberate "
                        f"caliber change; baseline resets here)")
                    continue
                hard.append(f"anchor {field} drifted {d:.0%} "
                            f"(> 50%) vs previous feed")
                pools_failed = True
                anchor_anomaly = True

    # --- LP drift vs its own valid baseline (warning + anomaly input) ---
    lp_drift_bad = False
    if (lp_pools is not None and prev_lp_pools
            and abs(lp_pools - prev_lp_pools) / prev_lp_pools
            > LP_DRIFT_MAX):
        lp_drift_bad = True
        warnings.append(f"lp feed count drifted: {prev_lp_pools} -> "
                        f"{lp_pools} (> 30%)")

    # --- feed shrink: caliber-agnostic judgement (v2 core fix) ---
    if (feed_pools is not None and prev_feed_pools is not None
            and prev_feed_pools >= SHRINK_MIN_PREV):
        ratio = feed_pools / prev_feed_pools
        if ratio < SHRINK_WARN_RATIO:
            anomalies = []
            if gauge_losses:
                anomalies.append(f"gauge losses {gauge_losses}")
            if anchor_anomaly:
                anomalies.append("anchor anomaly")
            if coinbase_low:
                anomalies.append(f"coinbase symbols "
                                 f"{coinbase_symbols} < {COINBASE_MIN}")
            if coinbase_failed:
                anomalies.append("coinbase anchor/coverage failure")
            if lp_drift_bad:
                anomalies.append("lp count drift > 30%")
            if ratio < SHRINK_HARD_RATIO and anomalies:
                hard.append(f"pools feed shrank: {feed_pools} < 50% of "
                            f"previous {prev_feed_pools}, with health "
                            f"anomalies: {'; '.join(anomalies)}")
                pools_failed = True
            elif anomalies:
                warnings.append(
                    f"pools feed shrank: {prev_feed_pools} -> "
                    f"{feed_pools} ({(1 - ratio):.0%} drop), with "
                    f"health anomalies: {'; '.join(anomalies)}")
            else:
                warnings.append(
                    f"pools feed shrank: {prev_feed_pools} -> "
                    f"{feed_pools} ({(1 - ratio):.0%} drop) but raw "
                    f"universe and all other health checks are green; "
                    f"deploying the new feed -- suspected caliber/"
                    f"filter change, not a read failure")

    if raw_failed or coinbase_failed:
        # The collapsed read / price source produced both feeds;
        # both are suspect.
        pools_failed = True
        lp_failed = True

    # --- restore: per feed, only from a VALID baseline ---
    deployed = not hard
    if pools_failed:
        if prev_pools is not None:
            shutil.copyfile(prev_pools_path, args.pools)
            warnings.append("restored previous pools feed over the "
                            "new one")
        else:
            warnings.append("no valid previous pools feed available "
                            "to restore; new pools feed kept as-is")
    if lp_failed:
        if prev_lp is not None:
            shutil.copyfile(prev_lp_path, args.lp)
            warnings.append("restored previous lp feed over the new one")
        else:
            warnings.append("no valid previous lp feed available to "
                            "restore; new lp feed kept as-is")

    gen = None
    if isinstance(new_doc, dict):
        gen = new_doc.get("generated_at")
    if not gen:
        gen = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

    status = {
        "generated_at": gen,
        "deployed": deployed,
        "hard_failures": hard,
        "warnings": warnings,
        "feed_pools": feed_pools,
        "prev_feed_pools": prev_feed_pools,
        "lp_pools": lp_pools,
        "gauge_losses": gauge_losses,
        "coinbase_symbols": coinbase_symbols,
        "raw_pools": raw_pools,
        "raw_gauged": raw_gauged,
        "prev_raw_pools": prev_raw_pools,
        "price_tokens_corrected": pg_corrected,
        "price_tokens_unverified": pg_unverified_tokens,
        "price_pools_unverified": pg_unverified_pools,
        "sugar_candidates": sugar_candidates,
        "sugar_matched": sugar_matched,
        "sugar_missing": sugar_missing,
        "prev_coinbase_symbols": prev_coinbase_symbols,
        "coinbase_critical_missing": coinbase_critical_missing,
    }
    out_dir = os.path.dirname(os.path.abspath(args.status_out))
    os.makedirs(out_dir, exist_ok=True)
    with open(args.status_out, "w") as f:
        json.dump(status, f, indent=1)
    print(json.dumps(status, indent=1))
    print(f"quality gate: deployed={deployed} "
          f"hard={len(hard)} warnings={len(warnings)}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
