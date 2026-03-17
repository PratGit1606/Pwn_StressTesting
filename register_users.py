#!/usr/bin/env python3
"""
setup_users.py — register test users and set them up for stress testing
=======================================================================
Does everything in one shot:
  1. Registers each user with the commitment field
  2. Waits between registrations to avoid CTFd rate limiting
  3. Promotes all users to admin via direct DB query
  4. Joins all users to the target dojo via direct DB query

Steps 3 and 4 use `docker exec` so no API rate limiting applies.

Usage:
    python setup_users.py --count 40 --dojo-id 294358140
    python setup_users.py --count 40 --dojo-id 294358140 --start-from 21
"""

import argparse
import asyncio
import re
import subprocess
import sys
import time

try:
    import aiohttp
except ImportError:
    sys.exit("[!] pip install aiohttp")

COMMITMENT = "I have read the ground rules and commit to not publish pwn.college writeups on the internet."
BASE_URL   = "http://localhost.pwn.college"


def _nonce(html):
    m = (
        re.search(r"'csrfNonce':\s*\"([^\"]+)\"", html) or
        re.search(r'name="nonce"[^>]*value="([^"]+)"', html) or
        re.search(r'value="([^"]+)"[^>]*name="nonce"', html)
    )
    return m.group(1) if m else ""


async def register_one(session, base_url, username, email, password):
    try:
        async with session.get(
            f"{base_url}/register",
            timeout=aiohttp.ClientTimeout(total=15),
        ) as r:
            nonce = _nonce(await r.text())

        if not nonce:
            return "no_nonce"

        async with session.post(
            f"{base_url}/register",
            data={
                "name":                 username,
                "email":                email,
                "password":             password,
                "_submit":              "Submit",
                "nonce":                nonce,
                "commitment_verified":  COMMITMENT,
            },
            allow_redirects=False,
            timeout=aiohttp.ClientTimeout(total=15),
        ) as r:
            if r.status == 302:
                return "ok"
            elif r.status == 429:
                return "rate_limited"
            else:
                body = await r.text()
                if "already" in body.lower():
                    return "already"
                return f"failed_{r.status}"
    except Exception as e:
        return f"error:{e}"


def db_query(dojo_container, sql):
    result = subprocess.run(
        ["docker", "exec", dojo_container,
         "docker", "exec", "db",
         "psql", "-U", "ctfd", "ctfd", "-c", sql],
        capture_output=True, text=True, timeout=15,
    )
    return result.stdout, result.returncode


def promote_to_admin(dojo_container, prefix):
    print(f"\n[db] Promoting all {prefix}* users to admin...")
    out, rc = db_query(
        dojo_container,
        f"UPDATE users SET type='admin' WHERE name LIKE '{prefix}%';"
    )
    if rc == 0:
        print(f"     Done.")
    else:
        print(f"     [!] Failed: {out}")


def join_dojo(dojo_container, dojo_id, prefix):
    print(f"\n[db] Joining all {prefix}* users to dojo_id={dojo_id}...")
    out, rc = db_query(
        dojo_container,
        f"""
        INSERT INTO dojo_users (dojo_id, user_id, type)
        SELECT {dojo_id}, id, 'student'
        FROM users
        WHERE name LIKE '{prefix}%'
        ON CONFLICT DO NOTHING;
        """
    )
    if rc == 0:
        print(f"     Done.")
    else:
        print(f"     [!] Failed: {out}")


def verify(dojo_container, prefix, dojo_id):
    print(f"\n[db] Verifying...")
    out, _ = db_query(
        dojo_container,
        f"""
        SELECT u.name, u.type, 
               CASE WHEN du.user_id IS NOT NULL THEN 'yes' ELSE 'no' END as in_dojo
        FROM users u
        LEFT JOIN dojo_users du ON du.user_id = u.id AND du.dojo_id = {dojo_id}
        WHERE u.name LIKE '{prefix}%'
        ORDER BY u.name;
        """
    )
    print(out)


async def main():
    p = argparse.ArgumentParser(description=__doc__,
                                formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--url",            default=BASE_URL)
    p.add_argument("--count",          type=int, default=40,
                   help="Total number of users to create (default 40)")
    p.add_argument("--start-from",     type=int, default=1,
                   help="Start numbering from this index (default 1, use 21 to add users 21-40)")
    p.add_argument("--prefix",         default="testuser")
    p.add_argument("--pass-prefix",    default="testpass")
    p.add_argument("--email-domain",   default="stress.test")
    p.add_argument("--dojo-id",        type=int, required=True,
                   help="Numeric dojo_id from DB (e.g. 294358140)")
    p.add_argument("--dojo-container", default="dojo",
                   help="Outer docker container name (default: dojo)")
    p.add_argument("--delay",          type=float, default=3.0,
                   help="Seconds between registrations to avoid rate limiting (default 3)")
    p.add_argument("--skip-register",  action="store_true",
                   help="Skip registration, only do DB promotion and dojo join")
    args = p.parse_args()

    end = args.start_from + args.count - 1
    print(f"Setting up testuser{args.start_from}–testuser{end}")
    print(f"Target dojo_id: {args.dojo_id}")
    print(f"Delay between registrations: {args.delay}s")
    print()

    if not args.skip_register:
        connector = aiohttp.TCPConnector(ssl=False)
        async with aiohttp.ClientSession(connector=connector) as session:
            ok = skip = fail = 0
            for i in range(args.start_from, end + 1):
                username = f"{args.prefix}{i}"
                email    = f"{username}@{args.email_domain}"
                password = f"{args.pass_prefix}{i}"

                result = await register_one(session, args.url, username, email, password)

                if result == "ok":
                    ok += 1
                    print(f"  [+] {username}")
                elif result == "already":
                    skip += 1
                    print(f"  [-] {username}  (already exists)")
                elif result == "rate_limited":
                    fail += 1
                    print(f"  [!] {username}  rate limited — increase --delay")
                else:
                    fail += 1
                    print(f"  [✗] {username}  {result}")

                if i < end:
                    time.sleep(args.delay)

            print(f"\nRegistration: {ok} created, {skip} skipped, {fail} failed")

    # DB operations — no rate limiting, direct SQL
    promote_to_admin(args.dojo_container, args.prefix)
    join_dojo(args.dojo_container, args.dojo_id, args.prefix)
    verify(args.dojo_container, args.prefix, args.dojo_id)


asyncio.run(main())