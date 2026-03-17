#!/usr/bin/env python3
import argparse
import asyncio
import datetime
import json
import os
import re
import statistics
import subprocess
import sys
import time
from dataclasses import dataclass, field
from typing import Optional
import aiohttp


TIMEOUT_START  = 90
TIMEOUT_STOP   = 30
TIMEOUT_HTTP   = 10

CTFD_READ_ENDPOINTS = [
    "/api/v1/scoreboard",
    "/api/v1/challenges",
    "/api/v1/users?page=1",
    "/api/v1/statistics/users",
    "/api/v1/statistics/submissions",
]

SCENARIOS = [
    ("smoke",        1,   0.0),
    ("baseline",     5,   0.0),
    ("ramp_10",     10,   0.5),
    ("spike_10",    10,   0.0),   
    ("repeat_10",   10,   0.0),   
]

LOGIN_STAGGER = 0.15


@dataclass
class ContainerResult:
    user_idx:     int
    start_t:      float = 0.0
    started_t:    float = 0.0
    stopped_t:    float = 0.0
    start_ok:     bool  = False
    stop_ok:      bool  = False
    start_error:  Optional[str] = None
    stop_error:   Optional[str] = None

    @property
    def spin_up_s(self): return (self.started_t - self.start_t) if self.start_ok else None
    @property
    def teardown_s(self): return (self.stopped_t - self.started_t) if self.stop_ok else None


@dataclass
class InfraSample:
    ts:               float
    pg_active_conns:  Optional[int]
    pg_db_size_mb:    Optional[float]
    redis_used_mb:    Optional[float]
    redis_connected:  Optional[int]
    redis_ops_sec:    Optional[int]
    btrfs_used_gb:    Optional[float]
    btrfs_free_gb:    Optional[float]
    btrfs_subvols:    Optional[int]
    workspace_count:  int = 0
    prom_ok:          bool = False


@dataclass
class DBLoadResult:
    endpoint:  str
    status:    Optional[int]
    latency_s: float
    error:     Optional[str]


@dataclass
class ScenarioReport:
    label:             str
    n_users:           int
    ramp_delay:        float
    wall_time:         float = 0.0
    container_results: list  = field(default_factory=list)
    infra_samples:     list  = field(default_factory=list)
    db_results:        list  = field(default_factory=list)


def _dojo_exec(outer, *args, input_text=None, timeout=15):
    cmd = ["docker", "exec"]
    if input_text is not None:
        cmd += ["-i"]
    cmd += [outer, *args]
    try:
        r = subprocess.run(cmd, input=input_text, capture_output=True,
                           text=True, timeout=timeout)
        return r.stdout, r.stderr, r.returncode
    except subprocess.TimeoutExpired:
        return "", "timeout", -1
    except Exception as e:
        return "", str(e), -1


def probe_postgres(outer):
    sql = ("SELECT count(*) FROM pg_stat_activity WHERE state='active';\n"
           "SELECT pg_database_size('ctfd') / 1048576.0;\n")
    stdout, _, rc = _dojo_exec(outer, "dojo", "db", input_text=sql)
    result = {}
    if rc == 0:
        nums = re.findall(r"(\d+(?:\.\d+)?)", stdout)
        if len(nums) >= 1:
            result["active_conns"] = int(nums[0])
        if len(nums) >= 2:
            result["db_size_mb"] = float(nums[1])
    return result


def probe_redis(outer):
    stdout, _, rc = _dojo_exec(outer, "docker", "exec", "cache",
                               "redis-cli", "INFO", "stats", "memory", "clients")
    result = {}
    if rc != 0:
        return result
    for line in stdout.splitlines():
        if line.startswith("used_memory:"):
            result["used_mb"] = int(line.split(":")[1].strip()) / 1_048_576
        elif line.startswith("connected_clients:"):
            result["connected"] = int(line.split(":")[1].strip())
        elif line.startswith("instantaneous_ops_per_sec:"):
            result["ops_sec"] = int(line.split(":")[1].strip())
    return result


def probe_btrfs(outer):
    result = {}
    stdout, _, rc = _dojo_exec(outer, "btrfs", "filesystem", "usage", "-b", "/data/homes")
    if rc == 0:
        for line in stdout.splitlines():
            if "Used:" in line:
                m = re.search(r"(\d+)", line)
                if m:
                    result["used_gb"] = int(m.group(1)) / 1_073_741_824
            if "Free" in line and "estimated" in line:
                m = re.search(r"(\d+)", line)
                if m:
                    result["free_gb"] = int(m.group(1)) / 1_073_741_824
    stdout, _, rc = _dojo_exec(outer, "btrfs", "subvolume", "list", "/data/homes")
    if rc == 0:
        result["subvols"] = len([l for l in stdout.splitlines() if l.strip()])
    return result


def probe_workspace_containers(outer):
    stdout, _, rc = _dojo_exec(outer, "docker", "ps", "-q",
                               "--filter", "label=pwn.college.user")
    if rc == 0:
        return len([l for l in stdout.strip().splitlines() if l])
    stdout, _, rc = _dojo_exec(outer, "docker", "ps", "--format", "{{.Names}}")
    if rc == 0:
        return sum(1 for l in stdout.splitlines()
                   if re.match(r"user-\d+", l) or "challenge" in l)
    return 0


def probe_prometheus(outer):
    _, _, rc = _dojo_exec(outer, "curl", "-sf",
                          "http://prometheus:9090/-/ready", timeout=5)
    return rc == 0


async def collect_infra_sample(outer, loop):
    pg    = await loop.run_in_executor(None, probe_postgres, outer)
    redis = await loop.run_in_executor(None, probe_redis, outer)
    btrfs = await loop.run_in_executor(None, probe_btrfs, outer)
    ws    = await loop.run_in_executor(None, probe_workspace_containers, outer)
    prom  = await loop.run_in_executor(None, probe_prometheus, outer)
    return InfraSample(
        ts=time.monotonic(),
        pg_active_conns=pg.get("active_conns"),
        pg_db_size_mb=pg.get("db_size_mb"),
        redis_used_mb=redis.get("used_mb"),
        redis_connected=redis.get("connected"),
        redis_ops_sec=redis.get("ops_sec"),
        btrfs_used_gb=btrfs.get("used_gb"),
        btrfs_free_gb=btrfs.get("free_gb"),
        btrfs_subvols=btrfs.get("subvols"),
        workspace_count=ws,
        prom_ok=prom,
    )


# ── auth helpers ──────────────────────────────────────────────────────────────

def _nonce(html):
    m = (re.search(r'name="nonce"[^>]*value="([^"]+)"', html) or
         re.search(r'value="([^"]+)"[^>]*name="nonce"', html) or
         re.search(r"'csrfNonce':\s*\"([^\"]+)\"", html))
    return m.group(1) if m else ""


async def ctfd_login(session, base_url, username, password):
    """
    Log in to CTFd. Returns a fresh CSRF token on success, None on failure.
    The dojo uses csrfNonce which must be fetched AFTER login from a fresh page.
    """
    try:
        async with session.get(f"{base_url}/login",
                               timeout=aiohttp.ClientTimeout(total=TIMEOUT_HTTP)) as r:
            nonce = _nonce(await r.text())
        async with session.post(
            f"{base_url}/login",
            data={"name": username, "password": password,
                  "_submit": "Submit", "nonce": nonce},
            allow_redirects=True,
            timeout=aiohttp.ClientTimeout(total=TIMEOUT_HTTP),
        ) as r:
            if r.status != 200 or "incorrect" in (await r.text()).lower():
                return None
        async with session.get(f"{base_url}/",
                               timeout=aiohttp.ClientTimeout(total=TIMEOUT_HTTP)) as r:
            fresh = _nonce(await r.text())
            return fresh if fresh else None
    except Exception:
        return None


# ── container API ─────────────────────────────────────────────────────────────

async def container_start(session, base_url, dojo, module, challenge):
    try:
        async with session.post(
            f"{base_url}/pwncollege_api/v1/docker",
            json={"dojo": dojo, "module": module, "challenge": challenge},
            timeout=aiohttp.ClientTimeout(total=TIMEOUT_START),
        ) as r:
            status = r.status
            try:
                body = await r.json(content_type=None)
            except Exception:
                body = {}
            if status == 200 and body.get("success"):
                return True, None, status
            elif status == 403:
                return False, "forbidden", status
            elif status == 429:
                return False, "rate_limited", status
            elif status == 500:
                err = (body.get("error") or body.get("message") or "")[:80]
                return False, f"server_500:{err}", status
            else:
                return False, f"http_{status}", status
    except asyncio.TimeoutError:
        return False, f"timeout_{TIMEOUT_START}s", None
    except aiohttp.ClientConnectorError:
        return False, "conn_refused", None
    except Exception as e:
        return False, f"exc:{type(e).__name__}", None


async def container_stop(session, base_url):
    """
    DELETE requires Content-Type: application/json — nginx rejects DELETE
    without it (discovered during live testing).
    """
    try:
        async with session.delete(
            f"{base_url}/pwncollege_api/v1/docker",
            headers={"Content-Type": "application/json"},
            timeout=aiohttp.ClientTimeout(total=TIMEOUT_STOP),
        ) as r:
            try:
                body = await r.json(content_type=None)
            except Exception:
                body = {}
            ok = r.status == 200 and body.get("success")
            return ok, f"http_{r.status}", r.status
    except asyncio.TimeoutError:
        return False, f"timeout_{TIMEOUT_STOP}s", None
    except Exception as e:
        return False, f"exc:{type(e).__name__}", None


# ── pre-auth + container worker ───────────────────────────────────────────────

async def preauth_worker(user_idx, username, password, base_url):
    """
    Log in and return (user_idx, session, csrf_token).
    Logins are staggered by LOGIN_STAGGER seconds to avoid CTFd's per-IP
    login rate limiter (hard cap ~10-11 simultaneous logins per window,
    discovered during spike_20 live testing).
    """
    await asyncio.sleep(user_idx * LOGIN_STAGGER)
    connector = aiohttp.TCPConnector(ssl=False)
    session = aiohttp.ClientSession(connector=connector)
    csrf = await ctfd_login(session, base_url, username, password)
    if csrf:
        session.headers.update({"CSRF-Token": csrf})
    return user_idx, session, csrf


async def container_worker(user_idx, session, base_url, dojo, module,
                           challenge, semaphore, hold_secs):
    """
    Fire container start immediately (no delay) — all workers race together
    after pre-auth phase. This isolates container capacity from login rate
    limiting.
    """
    result = ContainerResult(user_idx=user_idx)
    async with semaphore:
        result.start_t = time.monotonic()
        ok, err, _ = await container_start(session, base_url, dojo, module, challenge)
        result.started_t  = time.monotonic()
        result.start_ok   = ok
        result.start_error = err

        if ok:
            print(f"  [✓] u{user_idx:03d}  start={result.spin_up_s:.2f}s")
            if hold_secs > 0:
                await asyncio.sleep(hold_secs)
            ok2, err2, _ = await container_stop(session, base_url)
            result.stopped_t = time.monotonic()
            result.stop_ok   = ok2
            result.stop_error = err2
            icon = "✓" if ok2 else "✗"
            print(f"    [{icon}] u{user_idx:03d}  teardown={result.teardown_s:.2f}s"
                  f"  stop={err2 or 'ok'}")
        else:
            print(f"  [✗] u{user_idx:03d}  {err}")

    await session.close()
    return result


# ── infra monitor ─────────────────────────────────────────────────────────────

async def infra_monitor_loop(outer, samples, stop_event, interval=4.0):
    loop = asyncio.get_running_loop()
    while not stop_event.is_set():
        sample = await collect_infra_sample(outer, loop)
        samples.append(sample)
        print(
            f"  [inf] ws={sample.workspace_count}"
            f"  pg_conn={sample.pg_active_conns or '?'}"
            f"  redis_mb={f'{sample.redis_used_mb:.1f}' if sample.redis_used_mb else '?'}"
            f"  btrfs_free={f'{sample.btrfs_free_gb:.1f}GB' if sample.btrfs_free_gb else '?'}"
            f"  btrfs_subvols={sample.btrfs_subvols or '?'}"
            f"  prom={'up' if sample.prom_ok else 'down'}"
        )
        await asyncio.sleep(interval)


# ── CTFd DB load ──────────────────────────────────────────────────────────────

async def db_load_worker(session, base_url, n_reqs, results):
    import random
    for _ in range(n_reqs):
        ep = random.choice(CTFD_READ_ENDPOINTS)
        t0 = time.monotonic()
        status, err = None, None
        try:
            async with session.get(f"{base_url}{ep}",
                                   timeout=aiohttp.ClientTimeout(total=TIMEOUT_HTTP)) as r:
                await r.read()
                status = r.status
        except asyncio.TimeoutError:
            err = "timeout"
        except Exception as e:
            err = type(e).__name__
        results.append(DBLoadResult(ep, status, time.monotonic() - t0, err))


async def run_db_load(base_url, username, password, n_workers, n_reqs):
    print(f"\n  [db] {n_workers} workers × {n_reqs} requests against CTFd endpoints")
    results, sessions, tasks = [], [], []
    for _ in range(n_workers):
        s = aiohttp.ClientSession(connector=aiohttp.TCPConnector(ssl=False))
        await ctfd_login(s, base_url, username, password)
        sessions.append(s)
        tasks.append(db_load_worker(s, base_url, n_reqs, results))
    await asyncio.gather(*tasks)
    for s in sessions:
        await s.close()

    ok   = [r for r in results if r.status and 200 <= r.status < 300]
    lats = sorted(r.latency_s for r in ok)
    errs = [r for r in results if r.error]
    if lats:
        p95 = lats[int(0.95 * len(lats))]
        print(f"  [db] {len(ok)}/{len(results)} ok  "
              f"p50={statistics.median(lats):.3f}s  "
              f"p95={p95:.3f}s  max={max(lats):.3f}s  errors={len(errs)}")
    else:
        print(f"  [db] 0/{len(results)} ok")
    return results


# ── scenario runner ───────────────────────────────────────────────────────────

async def run_scenario(label, n_users, ramp_delay, cfg):
    base_url  = cfg["base_url"]
    dojo      = cfg["dojo"]
    module    = cfg["module"]
    challenge = cfg["challenge"]
    hold_secs = cfg.get("hold_secs", 3.0)
    outer     = cfg.get("dojo_container", "dojo")
    db_workers = cfg.get("db_workers") or min(n_users, 10)
    db_reqs    = cfg.get("db_requests_per_worker", 20)

    def uname(i):
        return (cfg["user_prefix"] + str(i)) if cfg.get("user_prefix") else cfg["admin_user"]
    def upass(i):
        return (cfg["pass_prefix"] + str(i)) if cfg.get("pass_prefix") else cfg["admin_pass"]

    print(f"\n{'='*66}")
    print(f"  {label}  ·  {n_users} users  ·  ramp={ramp_delay}s/user")
    print(f"{'='*66}")

    report   = ScenarioReport(label=label, n_users=n_users, ramp_delay=ramp_delay)
    stop_evt = asyncio.Event()
    sem      = asyncio.Semaphore(n_users)

    monitor = asyncio.create_task(
        infra_monitor_loop(outer, report.infra_samples, stop_evt)
    )

    # ── Phase 1: pre-authenticate all users (staggered to beat rate limiter) ──
    print(f"  [auth] Pre-authenticating {n_users} users "
          f"(stagger={LOGIN_STAGGER}s, ~{n_users * LOGIN_STAGGER:.0f}s total)...")

    auth_results = await asyncio.gather(*[
        preauth_worker(i, uname(i), upass(i), base_url)
        for i in range(1, n_users + 1)
    ])

    authed  = [(i, s, csrf) for i, s, csrf in auth_results if csrf]
    failed  = [(i, s, csrf) for i, s, csrf in auth_results if not csrf]

    print(f"  [auth] {len(authed)} authenticated, {len(failed)} failed")

    for i, s, _ in failed:
        await s.close()
        report.container_results.append(ContainerResult(
            user_idx=i,
            start_t=time.monotonic(),
            started_t=time.monotonic(),
            start_ok=False,
            start_error="login_failed",
        ))

    # ── Phase 2: fire all container starts simultaneously ─────────────────────
    print(f"  [auth] Firing {len(authed)} container starts simultaneously...")
    t0 = time.monotonic()

    raw = await asyncio.gather(*[
        container_worker(i, s, base_url, dojo, module, challenge, sem, hold_secs)
        for i, s, csrf in authed
    ], return_exceptions=True)

    report.wall_time = time.monotonic() - t0

    for r in raw:
        if isinstance(r, ContainerResult):
            report.container_results.append(r)

    # ── Phase 3: CTFd DB load ─────────────────────────────────────────────────
    report.db_results = await run_db_load(
        base_url, cfg["admin_user"], cfg["admin_pass"], db_workers, db_reqs
    )

    stop_evt.set()
    monitor.cancel()

    _summarise(report)
    return report


# ── summary helpers ───────────────────────────────────────────────────────────

def _peak(samples, attr):
    vals = [getattr(s, attr) for s in samples if getattr(s, attr) is not None]
    return f"{max(vals):.1f}" if vals else "?"

def _min(samples, attr):
    vals = [getattr(s, attr) for s in samples if getattr(s, attr) is not None]
    return f"{min(vals):.1f}" if vals else "?"

def _latest(samples, attr):
    vals = [getattr(s, attr) for s in samples if getattr(s, attr) is not None]
    return f"{vals[-1]:.1f}" if vals else "?"


def _summarise(r):
    cr      = r.container_results
    ok      = [x for x in cr if x.start_ok]
    bad     = [x for x in cr if not x.start_ok]
    lats    = [x.spin_up_s for x in ok]
    td_lats = [x.teardown_s for x in ok if x.teardown_s]
    pct     = 100 * len(ok) / max(1, len(cr))

    print(f"\n  ── Container lifecycle ──────────────────────────────")
    print(f"  Starts   {len(ok)}/{len(cr)}  ({pct:.0f}%)")
    if lats:
        print(f"  Spin-up  min={min(lats):.2f}s  p50={statistics.median(lats):.2f}s  max={max(lats):.2f}s")
    if td_lats:
        print(f"  Teardown min={min(td_lats):.2f}s  p50={statistics.median(td_lats):.2f}s  max={max(td_lats):.2f}s")
    if bad:
        ec = {}
        for x in bad:
            ec[x.start_error or "?"] = ec.get(x.start_error or "?", 0) + 1
        for k, v in sorted(ec.items(), key=lambda x: -x[1]):
            print(f"    {v:3d}×  {k}")

    if r.infra_samples:
        s = r.infra_samples
        print(f"\n  ── Infrastructure peaks ─────────────────────────────")
        print(f"  PostgreSQL  max_active_conns={_peak(s,'pg_active_conns')}  "
              f"db_size={_latest(s,'pg_db_size_mb')}MB")
        print(f"  Redis       max_used={_peak(s,'redis_used_mb')}MB  "
              f"max_clients={_peak(s,'redis_connected')}  "
              f"max_ops/s={_peak(s,'redis_ops_sec')}")
        print(f"  btrfs       max_subvols={_peak(s,'btrfs_subvols')}  "
              f"min_free={_min(s,'btrfs_free_gb')}GB")
        print(f"  Workspaces  peak={max(x.workspace_count for x in s)}")

    if r.db_results:
        ok_db = [x for x in r.db_results if x.status and 200 <= x.status < 300]
        ldb   = sorted(x.latency_s for x in ok_db)
        if ldb:
            print(f"\n  ── CTFd DB load ─────────────────────────────────────")
            print(f"  {len(ok_db)}/{len(r.db_results)} ok  "
                  f"p50={statistics.median(ldb):.3f}s  "
                  f"p95={ldb[int(0.95*len(ldb))]:.3f}s  "
                  f"max={max(ldb):.3f}s")

    print(f"\n  Wall time: {r.wall_time:.1f}s")


# ── suite runner ──────────────────────────────────────────────────────────────

async def run_suite(cfg):
    chosen   = cfg.get("scenarios", [s[0] for s in SCENARIOS])
    reports  = []
    cooldown = cfg.get("cooldown_secs", 15)

    for label, n_users, ramp_delay in SCENARIOS:
        if label not in chosen:
            continue
        report = await run_scenario(label, n_users, ramp_delay, cfg)
        reports.append(report)
        if label != chosen[-1]:
            print(f"\n  [cooldown {cooldown}s — letting containers drain]\n")
            await asyncio.sleep(cooldown)
    return reports


# ── output ────────────────────────────────────────────────────────────────────

def save_results(reports, out_dir):
    os.makedirs(out_dir, exist_ok=True)
    ts = datetime.datetime.utcnow().strftime("%Y%m%d_%H%M%S")

    data = []
    for r in reports:
        data.append({
            "label":    r.label,
            "n_users":  r.n_users,
            "wall_time": r.wall_time,
            "containers": [
                {"user": x.user_idx, "start_ok": x.start_ok, "stop_ok": x.stop_ok,
                 "spin_up_s": x.spin_up_s, "teardown_s": x.teardown_s,
                 "start_error": x.start_error, "stop_error": x.stop_error}
                for x in r.container_results
            ],
            "infra_peaks": {
                "pg_max_conns":      max((s.pg_active_conns or 0) for s in r.infra_samples) if r.infra_samples else None,
                "redis_max_mb":      max((s.redis_used_mb or 0)   for s in r.infra_samples) if r.infra_samples else None,
                "btrfs_subvols":     max((s.btrfs_subvols or 0)   for s in r.infra_samples) if r.infra_samples else None,
                "btrfs_min_free_gb": min((s.btrfs_free_gb or 0)   for s in r.infra_samples) if r.infra_samples else None,
                "peak_workspaces":   max(s.workspace_count         for s in r.infra_samples) if r.infra_samples else None,
            },
            "db_load": [
                {"endpoint": d.endpoint, "status": d.status,
                 "latency_s": d.latency_s, "error": d.error}
                for d in r.db_results
            ],
            "infra_timeline": [
                {"ts": s.ts, "ws": s.workspace_count,
                 "pg_conns": s.pg_active_conns, "redis_mb": s.redis_used_mb,
                 "btrfs_subvols": s.btrfs_subvols, "btrfs_free_gb": s.btrfs_free_gb}
                for s in r.infra_samples
            ],
        })

    json_path = os.path.join(out_dir, f"stress_{ts}.json")
    with open(json_path, "w") as f:
        json.dump(data, f, indent=2)

    # ── detailed txt report ───────────────────────────────────────────────────
    txt_lines = ["pwn.college dojo stress report", "=" * 60, ""]

    for r in reports:
        cr   = r.container_results
        ok   = [x for x in cr if x.start_ok]
        bad  = [x for x in cr if not x.start_ok]
        lats = [x.spin_up_s for x in ok]
        tds  = [x.teardown_s for x in ok if x.teardown_s]
        pct  = 100 * len(ok) / max(1, len(cr))

        txt_lines.append(f"{'='*60}")
        txt_lines.append(f"SCENARIO: {r.label}  |  {r.n_users} users  |  "
                         f"ramp={r.ramp_delay}s/user  |  wall={r.wall_time:.1f}s")
        txt_lines.append(f"{'='*60}")

        txt_lines.append(f"\n-- Container lifecycle --")
        txt_lines.append(f"  Starts    : {len(ok)}/{len(cr)} ({pct:.0f}%)")
        if lats:
            txt_lines.append(f"  Spin-up   : min={min(lats):.2f}s  "
                             f"p50={statistics.median(lats):.2f}s  "
                             f"max={max(lats):.2f}s  "
                             f"mean={statistics.mean(lats):.2f}s")
        if tds:
            txt_lines.append(f"  Teardown  : min={min(tds):.2f}s  "
                             f"p50={statistics.median(tds):.2f}s  "
                             f"max={max(tds):.2f}s")
        if bad:
            ec = {}
            for x in bad:
                ec[x.start_error or "?"] = ec.get(x.start_error or "?", 0) + 1
            txt_lines.append(f"  Failures  :")
            for k, v in sorted(ec.items(), key=lambda x: -x[1]):
                txt_lines.append(f"    {v:3d}x  {k}")

        txt_lines.append(f"\n  Per-user results:")
        for x in sorted(cr, key=lambda x: x.user_idx):
            spin = f"{x.spin_up_s:.2f}s"  if x.spin_up_s  else "N/A"
            td   = f"{x.teardown_s:.2f}s" if x.teardown_s else "N/A"
            serr = x.start_error or "ok"
            terr = x.stop_error  or "ok"
            icon = "✓" if x.start_ok else "✗"
            txt_lines.append(f"    [{icon}] user={x.user_idx:03d}  "
                             f"spin={spin}  teardown={td}  "
                             f"start_err={serr}  stop_err={terr}")

        if r.infra_samples:
            s = r.infra_samples
            txt_lines.append(f"\n-- Infrastructure peaks --")
            txt_lines.append(f"  PostgreSQL : max_active_conns={_peak(s,'pg_active_conns')}  "
                             f"db_size={_latest(s,'pg_db_size_mb')}MB")
            txt_lines.append(f"  Redis      : max_used={_peak(s,'redis_used_mb')}MB  "
                             f"max_clients={_peak(s,'redis_connected')}  "
                             f"max_ops/s={_peak(s,'redis_ops_sec')}")
            txt_lines.append(f"  btrfs      : max_subvols={_peak(s,'btrfs_subvols')}  "
                             f"min_free={_min(s,'btrfs_free_gb')}GB")
            txt_lines.append(f"  Workspaces : peak={max(x.workspace_count for x in s)}")
            txt_lines.append(f"\n  Infra timeline (every 4s):")
            for sample in s:
                txt_lines.append(
                    f"    t={sample.ts:.0f}"
                    f"  ws={sample.workspace_count}"
                    f"  pg={sample.pg_active_conns or '?'}"
                    f"  redis={f'{sample.redis_used_mb:.1f}MB' if sample.redis_used_mb else '?'}"
                    f"  btrfs_subvols={sample.btrfs_subvols or '?'}"
                    f"  btrfs_free={f'{sample.btrfs_free_gb:.1f}GB' if sample.btrfs_free_gb else '?'}"
                )

        if r.db_results:
            ok_db  = [x for x in r.db_results if x.status and 200 <= x.status < 300]
            ldb    = sorted(x.latency_s for x in ok_db)
            err_db = [x for x in r.db_results if x.error]
            txt_lines.append(f"\n-- CTFd DB load --")
            txt_lines.append(f"  Requests  : {len(ok_db)}/{len(r.db_results)} ok  errors={len(err_db)}")
            if ldb:
                txt_lines.append(f"  Latency   : p50={statistics.median(ldb):.3f}s  "
                                 f"p95={ldb[int(0.95*len(ldb))]:.3f}s  "
                                 f"max={max(ldb):.3f}s")
            by_ep = {}
            for x in r.db_results:
                by_ep.setdefault(x.endpoint, []).append(x.latency_s)
            txt_lines.append(f"  By endpoint:")
            for ep, lats_ep in sorted(by_ep.items()):
                txt_lines.append(f"    {ep:<42} p50={statistics.median(lats_ep):.3f}s  n={len(lats_ep)}")

        txt_lines.append("")

    # summary table at end
    txt_lines.append(f"{'='*60}")
    txt_lines.append("SUMMARY TABLE")
    txt_lines.append(f"{'='*60}")
    txt_lines.append(f"  {'Scenario':<14} {'Users':>5}  {'OK%':>5}  "
                     f"{'p50 spin':>9}  {'p50 td':>8}  {'DB p50':>8}  "
                     f"{'PG peak':>7}  {'WS peak':>7}")
    for r in reports:
        cr   = r.container_results
        ok   = [x for x in cr if x.start_ok]
        lats = [x.spin_up_s for x in ok]
        tds  = [x.teardown_s for x in ok if x.teardown_s]
        p50  = f"{statistics.median(lats):.2f}s" if lats else "N/A"
        p50t = f"{statistics.median(tds):.2f}s"  if tds  else "N/A"
        db_ok = [x for x in r.db_results if x.status and 200 <= x.status < 300]
        dbp50 = f"{statistics.median([x.latency_s for x in db_ok]):.3f}s" if db_ok else "N/A"
        pg  = max((s.pg_active_conns or 0) for s in r.infra_samples) if r.infra_samples else "?"
        ws  = max(s.workspace_count         for s in r.infra_samples) if r.infra_samples else "?"
        pct = 100 * len(ok) / max(1, len(cr))
        txt_lines.append(
            f"  {r.label:<14} {r.n_users:>5}  {pct:>4.0f}%  "
            f"{p50:>9}  {p50t:>8}  {dbp50:>8}  {str(pg):>7}  {str(ws):>7}"
        )

    txt_path = os.path.join(out_dir, f"stress_{ts}.txt")
    with open(txt_path, "w") as f:
        f.write("\n".join(txt_lines) + "\n")

    print(f"\n[+] {json_path}")
    print(f"[+] {txt_path}")


# ── CLI ───────────────────────────────────────────────────────────────────────

def build_parser():
    p = argparse.ArgumentParser(
        formatter_class=argparse.RawDescriptionHelpFormatter,
        description=__doc__,
    )
    p.add_argument("--url",            default="http://localhost.pwn.college")
    p.add_argument("--dojo",           default="example")
    p.add_argument("--module",         default="world")
    p.add_argument("--challenge",      default="earth")
    p.add_argument("--admin-user",     default="admin")
    p.add_argument("--admin-pass",     default="admin")
    p.add_argument("--user-prefix",    default="",
                   help="Workers log in as <prefix>1, <prefix>2, ...")
    p.add_argument("--pass-prefix",    default="")
    p.add_argument("--scenarios",      nargs="+",
                   default=[s[0] for s in SCENARIOS],
                   choices=[s[0] for s in SCENARIOS])
    p.add_argument("--hold-secs",      type=float, default=3.0,
                   help="Seconds each worker holds its container open (default 3)")
    p.add_argument("--cooldown-secs",  type=int,   default=15,
                   help="Seconds between scenarios (default 15)")
    p.add_argument("--db-workers",     type=int,   default=0)
    p.add_argument("--db-reqs",        type=int,   default=20)
    p.add_argument("--dojo-container", default="dojo")
    p.add_argument("--output",         default="./results")
    p.add_argument("--list",           action="store_true")
    return p


def main():
    args = build_parser().parse_args()

    if args.list:
        for label, n, delay in SCENARIOS:
            mode = "simultaneous" if delay == 0 else f"ramp {delay}s/user"
            print(f"  {label:<14} {n:>3} users  {mode}")
        sys.exit(0)

    outer = args.dojo_container
    if outer == "dojo" and os.environ.get("DOJO_CONTAINER"):
        outer = os.environ["DOJO_CONTAINER"]

    cfg = {
        "base_url":               args.url,
        "dojo":                   args.dojo,
        "module":                 args.module,
        "challenge":              args.challenge,
        "admin_user":             args.admin_user,
        "admin_pass":             args.admin_pass,
        "user_prefix":            args.user_prefix or None,
        "pass_prefix":            args.pass_prefix or None,
        "hold_secs":              args.hold_secs,
        "cooldown_secs":          args.cooldown_secs,
        "db_workers":             args.db_workers,
        "db_requests_per_worker": args.db_reqs,
        "dojo_container":         outer,
        "scenarios":              args.scenarios,
    }

    reports = asyncio.run(run_suite(cfg))

    print(f"\n{'='*66}")
    print(f"  FINAL COMPARISON")
    print(f"{'='*66}")
    print(f"  {'Scenario':<14} {'Users':>5}  {'OK%':>5}  {'p50 spin':>9}  "
          f"{'DB p50':>8}  {'PG peak':>7}  {'WS peak':>7}")
    for r in reports:
        cr   = r.container_results
        ok   = [x for x in cr if x.start_ok]
        lats = [x.spin_up_s for x in ok]
        p50  = f"{statistics.median(lats):.2f}s" if lats else "N/A"
        db_ok = [x for x in r.db_results if x.status and 200 <= x.status < 300]
        dbp50 = f"{statistics.median([x.latency_s for x in db_ok]):.3f}s" if db_ok else "N/A"
        pg  = max((s.pg_active_conns or 0) for s in r.infra_samples) if r.infra_samples else "?"
        ws  = max(s.workspace_count         for s in r.infra_samples) if r.infra_samples else "?"
        pct = 100 * len(ok) / max(1, len(cr))
        print(f"  {r.label:<14} {r.n_users:>5}  {pct:>4.0f}%  {p50:>9}  "
              f"{dbp50:>8}  {str(pg):>7}  {str(ws):>7}")
    print()

    save_results(reports, args.output)

    for r in reports:
        if r.container_results and not any(x.start_ok for x in r.container_results):
            print(f"[!] '{r.label}' — 0 successful starts")
            sys.exit(1)


if __name__ == "__main__":
    main()