#!/usr/bin/env python3
"""Read-only probe for the FxTwitter (FxEmbed) public JSON API.

Fetches the endpoints the planned fxtwitter fetcher will use and dumps each
raw response (status line, cache-relevant headers, body) into an output
directory so fixtures can be authored from real shapes. No X account, no
tokens, no writes anywhere. Not wired into CI.

Usage:
    python3 tools/fxtwitter_probe.py
    python3 tools/fxtwitter_probe.py --handle openai --out /tmp/fxtwitter-probe
    python3 tools/fxtwitter_probe.py --tweet-id 1234567890123456789

--tweet-id defaults to the newest id found in the timeline probe, so one run
also exercises /2/status/{id} and /2/conversation/{id} on a real tweet.

Only Python stdlib is used. Review the dumped JSON before hand-rewriting any
of it into tests/fixtures/fxtwitter/ (fixtures must not contain real user
data).
"""

from __future__ import annotations

import argparse
import json
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

CACHE_HEADERS = (
    "date",
    "age",
    "cf-cache-status",
    "cache-control",
    "etag",
    "last-modified",
    "x-served-by",
    "x-vercel-cache",
)


def get(base: str, path: str, attempts: int = 4) -> tuple[int, dict[str, str], str]:
    url = base.rstrip("/") + path
    request = urllib.request.Request(
        url,
        headers={"Accept": "application/json", "User-Agent": "xflow-probe/0.1"},
    )
    last_error: Exception | None = None
    for attempt in range(attempts):
        try:
            with urllib.request.urlopen(request, timeout=20) as response:
                return (
                    response.status,
                    {
                        k: v
                        for k, v in response.headers.items()
                        if k.lower() in CACHE_HEADERS
                    },
                    response.read().decode("utf-8", "replace"),
                )
        except urllib.error.HTTPError as error:  # 4xx/5xx bodies matter too
            return (
                error.code,
                {
                    k: v
                    for k, v in error.headers.items()
                    if k.lower() in CACHE_HEADERS
                },
                error.read().decode("utf-8", "replace"),
            )
        except (urllib.error.URLError, OSError) as error:  # transient network
            last_error = error
            if attempt + 1 < attempts:
                time.sleep(1.5 * (attempt + 1))
    raise RuntimeError(f"GET {url} failed after {attempts} attempts: {last_error}")


def save(out: Path, name: str, path: str, status: int, headers: dict[str, str], body: str) -> None:
    try:
        parsed = json.loads(body)
    except json.JSONDecodeError:
        parsed = None
    record = {
        "path": path,
        "status": status,
        "headers": headers,
        "body": parsed if parsed is not None else body,
    }
    target = out / f"{name}.json"
    target.write_text(json.dumps(record, ensure_ascii=False, indent=2), encoding="utf-8")
    body_note = "json" if parsed is not None else "non-json"
    print(f"[{status}] {path} -> {target.name} ({body_note}, {len(body)} bytes)")


def summarize_timeline(name: str, body: dict) -> None:
    """Print per-tweet observations for the not-yet-verified assumptions."""
    tweets = body.get("results") or []
    if not isinstance(tweets, list):
        print(f"  ({name}: unexpected body shape, top-level keys: {sorted(body)})")
        return
    print(f"  {name}: {len(tweets)} tweets")
    for index, tweet in enumerate(tweets):
        if not isinstance(tweet, dict):
            continue
        author = (tweet.get("author") or {}).get("screen_name")
        media = tweet.get("media") or {}
        facets = (tweet.get("raw_text") or {}) and (tweet.get("entities") or {})
        facet_types = sorted({f.get("type") for f in tweet.get("entities", {}).get("facets", []) or []})
        note = "note" in tweet
        fields = [
            f"id={tweet.get('id')}",
            f"@{author}",
            f"created_at={tweet.get('created_at')!r}",
            f"created_timestamp={tweet.get('created_timestamp')!r}",
            f"reposted_by={bool(tweet.get('reposted_by'))}",
            f"replying_to={bool(tweet.get('replying_to'))}",
            f"photos={len(media.get('photos') or [])}",
            f"videos={len(media.get('videos') or [])}",
            f"facet_types={facet_types}",
            f"card={'card' in tweet}",
            f"article={'article' in tweet}",
            f"note_field={note}",
            f"text_len={len(tweet.get('text') or '')}",
        ]
        print(f"    [{index}] " + " ".join(fields))
        video = (media.get("videos") or [{}])[0] if media.get("videos") else {}
        if video:
            formats = video.get("formats") or []
            print(
                f"        video formats: "
                + json.dumps(
                    [
                        {k: v for k, v in fmt.items() if k in ("format", "bitrate", "content_type", "url")}
                        for fmt in formats
                    ],
                    ensure_ascii=False,
                )[:400]
            )


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base", default="https://api.fxtwitter.com")
    parser.add_argument("--handle", default="x", help="public account to probe")
    parser.add_argument("--tweet-id", default=None, help="defaults to newest timeline tweet")
    parser.add_argument("--out", default="tools/fxtwitter_probe_out")
    args = parser.parse_args()

    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    handle = args.handle.lstrip("@")

    # 1. Profile (validate_account endpoint)
    path = f"/2/profile/{handle}"
    status, headers, body = get(args.base, path)
    save(out, "profile", path, status, headers, body)

    # 2. Timeline (fetch_source endpoint); also the source of a tweet id
    path = f"/2/profile/{handle}/statuses?count=6"
    status, headers, body = get(args.base, path)
    save(out, "timeline_count6", path, status, headers, body)
    tweet_id = args.tweet_id
    if status == 200:
        parsed = json.loads(body)
        summarize_timeline("timeline_count6", parsed)
        if tweet_id is None:
            tweets = parsed.get("results") or []
            for candidate in tweets:
                if isinstance(candidate, dict) and candidate.get("id"):
                    tweet_id = str(candidate["id"])
                    break

    # 2b. Oversized count: docs say count=6 returned 19; confirm truncation duty
    path = f"/2/profile/{handle}/statuses?count=100"
    status, headers, body = get(args.base, path)
    save(out, "timeline_count100", path, status, headers, body)
    if status == 200:
        parsed = json.loads(body)
        tweets = parsed.get("results") or []
        print(f"  timeline_count100: returned {len(tweets)} tweets for count=100")

    # 3. Single status (fetch_single_tweet endpoint)
    if tweet_id:
        path = f"/2/status/{tweet_id}"
        status, headers, body = get(args.base, path)
        save(out, "status", path, status, headers, body)

        # 4. Conversation (fetch_tweet_comments endpoint)
        path = f"/2/conversation/{tweet_id}"
        status, headers, body = get(args.base, path)
        save(out, "conversation", path, status, headers, body)
        if status == 200:
            parsed = json.loads(body)
            thread = parsed.get("thread") or []
            print(
                f"  conversation: {len(thread) if isinstance(thread, list) else '?'} thread entries"
                + (f", keys={sorted(parsed)}" if isinstance(parsed, dict) else "")
            )

    # 5. Error shapes (documented: nonexistent user -> HTTP 404)
    path = "/2/profile/xflow-probe-nonexistent-9q7z"
    status, headers, body = get(args.base, path)
    save(out, "error_user_not_found", path, status, headers, body)

    if tweet_id:
        path = f"/2/status/{tweet_id}0"  # syntactically valid, almost surely absent
        status, headers, body = get(args.base, path)
        save(out, "error_status_not_found", path, status, headers, body)

    path = "/2/status/not-a-number"
    status, headers, body = get(args.base, path)
    save(out, "error_status_invalid_id", path, status, headers, body)

    print(f"\nDone. Raw dumps in {out}/ — hand-rewrite into tests/fixtures/fxtwitter/ (no real user data).")
    return 0


if __name__ == "__main__":
    sys.exit(main())
