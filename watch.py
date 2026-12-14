"""Launch watcher: push a phone notification the moment a new model, system card or score shows up.

Each source is a URL plus a regex for the links (or ids) that mean "something new". A run
fetches every source, compares what it finds with data/watch/seen.json, and sends one ntfy
push per source that grew. The first run of a source only records what is there (no flood).

Push: https://ntfy.sh/<NTFY_TOPIC> (free, no account; subscribe in the ntfy phone app).
Without NTFY_TOPIC it prints instead, so it is safe to run locally.

    python pipeline/watch.py            # check all, notify, save state
    python pipeline/watch.py --dry      # check all, print, save nothing
"""
from __future__ import annotations

import json
import os
import re
import sys
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent
STATE = ROOT / "data" / "watch" / "seen.json"
LOG = ROOT / "data" / "watch" / "events.jsonl"
UA = "Mozilla/5.0 (compatible; ai-progress-watch/1.0)"

# name, url, kind, pattern. kind "links": regex over the page text, group 1 = the new thing.
# kind "openrouter": JSON model ids. Patterns are deliberately narrow so a nav-bar change is not news.
SOURCES = [
    ("Guessed next-model URLs", "https://deploymentsafety.openai.com/", "probe", None),
    ("OpenRouter new model ids", "https://openrouter.ai/api/v1/models", "openrouter", None),
    ("OpenAI system cards", "https://deploymentsafety.openai.com/", "links",
     r'href="(?:https://deploymentsafety\.openai\.com)?(/[a-z0-9][a-z0-9.\-]+)/?"'),
    ("OpenAI news", "https://openai.com/news/rss.xml", "links", r"<link>(https://openai\.com/index/[^<]+)</link>"),
    ("Anthropic system cards", "https://www.anthropic.com/system-cards", "links",
     r'href="(https?://[^"]*(?:system-card|assets\.claude\.com/[0-9a-f]+\.pdf)[^"]*)"'),
    ("Anthropic news", "https://www.anthropic.com/news", "links", r'href="(/news/[a-z0-9\-]+)"'),
    # deepmind.google returns an empty shell to datacenter IPs (GitHub runners); the blog feeds do not.
    ("Google DeepMind blog", "https://blog.google/technology/google-deepmind/rss/", "links", r"<link>(https://[^<]+)</link>"),
    ("Gemini blog", "https://blog.google/products/gemini/rss/", "links", r"<link>(https://[^<]+)</link>"),
    # AA's /models page lists its most recently added models; a new slug = AA has scored it.
    ("Artificial Analysis models", "https://artificialanalysis.ai/models", "links", r"/models/([a-z0-9][a-z0-9\-.]+)"),
    ("Priors (Holter) data commits", "https://github.com/adamholter/priors/commits/main.atom", "links",
     r"<id>tag:github\.com,2008:Grit::Commit/([0-9a-f]{40})</id>"),
    ("Epoch benchmarking hub", "https://epoch.ai/benchmarks", "links", r'href="(/benchmarks/[a-z0-9\-]+)"'),
] + [
    # Open-weights labs ship on Hugging Face first, often hours before OpenRouter or any evaluator
    # (DeepSeek V4.1 Flash 1214, Dec 14). The model card carries the lab's own scores.
    (f"Hugging Face: {org}", f"https://huggingface.co/api/models?author={org}&sort=createdAt&direction=-1&limit=30", "hf", None)
    for org in ("deepseek-ai", "moonshotai", "MiniMaxAI", "Qwen", "zai-org", "mistralai", "google", "openai",
                "meta-llama", "nvidia", "xai-org")
]


# Guessed next URLs: pages often go live minutes before the announcement. Each guess is a
# separate check; one that flips from 404 to 200 is the alert. Bump the versions after a launch.
OPENAI_TIERS = {"astra": "6.3", "sol": "6.2", "terra": "6.1", "luna": "6"}
ANTHROPIC = ["claude-opus-5-6", "claude-sonnet-5-6", "claude-haiku-5-6", "claude-opus-6", "claude-sonnet-6",
             "claude-fable-5-3-mythos-5-3", "claude-fable-6-mythos-6"]


def _next_versions(v: str) -> list[str]:
    major, _, minor = v.partition(".")
    m = int(minor or 0)
    return [f"{major}.{m + 1}", f"{major}.{m + 2}", str(int(major) + 1)]


def probe_urls() -> list[str]:
    urls = []
    for tier, cur in OPENAI_TIERS.items():
        for v in _next_versions(cur):
            slug = f"gpt-{v.replace('.', '-')}-{tier}"
            urls += [f"https://deploymentsafety.openai.com/{slug}", f"https://openai.com/index/introducing-{slug}/",
                     f"https://artificialanalysis.ai/models/{slug}", f"https://openrouter.ai/openai/gpt-{v}-{tier}"]
    for slug in ANTHROPIC:
        urls += [f"https://www.anthropic.com/{slug}-system-card", f"https://artificialanalysis.ai/models/{slug}"]
    return urls


def _live(url: str) -> bool:
    try:
        req = urllib.request.Request(url, headers={"User-Agent": UA})
        with urllib.request.urlopen(req, timeout=20) as r:
            return r.status == 200
    except Exception:
        return False


def fetch(url: str) -> str:
    req = urllib.request.Request(url, headers={"User-Agent": UA, "Accept": "*/*"})
    with urllib.request.urlopen(req, timeout=30) as r:
        return r.read().decode("utf-8", "replace")


def items(kind: str, url: str, pattern: str | None) -> set[str]:
    body = fetch(url)
    if kind == "probe":
        from concurrent.futures import ThreadPoolExecutor
        urls = probe_urls()
        with ThreadPoolExecutor(16) as ex:
            live = list(ex.map(_live, urls))
        return {u for u, ok in zip(urls, live) if ok} or {"(none live yet)"}
    if kind == "openrouter":
        return {m["id"] for m in json.loads(body)["data"]}
    if kind == "hf":
        return {m["id"] for m in json.loads(body)}
    return set(re.findall(pattern, body))


def push(title: str, lines: list[str], click: str) -> None:
    topic = os.environ.get("NTFY_TOPIC")
    text = "\n".join(lines[:8]) + (f"\n+{len(lines) - 8} more" if len(lines) > 8 else "")
    if not topic:
        print(f"[would push] {title}\n{text}\n")
        return
    req = urllib.request.Request(
        f"https://ntfy.sh/{topic}", data=text.encode(), method="POST",
        headers={"Title": title.encode("ascii", "replace").decode(), "Click": click, "Tags": "rotating_light"})
    urllib.request.urlopen(req, timeout=20).read()


def main(dry: bool) -> int:
    seen = json.loads(STATE.read_text()) if STATE.exists() else {}
    now = datetime.now(timezone.utc).isoformat(timespec="seconds")
    failed = []
    for name, url, kind, pattern in SOURCES:
        try:
            found = items(kind, url, pattern)
        except Exception as e:  # one dead source must not silence the rest
            failed.append(f"{name}: {type(e).__name__} {e}"[:200])
            continue
        if not found:
            failed.append(f"{name}: pattern matched nothing (page format changed?)")
            continue
        old = set(seen.get(name, []))
        new = sorted(found - old)
        if name not in seen:
            print(f"{name}: baseline {len(found)} items")
        elif new:
            print(f"{name}: {len(new)} new -> {new[:5]}")
            if not dry:
                push(f"New: {name}", new, url)
                with LOG.open("a", encoding="utf-8") as f:
                    f.write(json.dumps({"at": now, "source": name, "new": new}) + "\n")
        else:
            print(f"{name}: no change ({len(found)})")
        seen[name] = sorted(old | found)
    for f in failed:
        print("FAILED", f)
    if not dry:
        STATE.parent.mkdir(parents=True, exist_ok=True)
        STATE.write_text(json.dumps(seen, indent=1, sort_keys=True))
    return 0


if __name__ == "__main__":
    sys.exit(main("--dry" in sys.argv))
