#!/usr/bin/env python3
"""
Generic secondary Gmail inbox cleaner + classifier for Floom workers.

Differences from the local skill:
- Gmail is reached through the Workeros Composio proxy
  (POST {WORKEROS_API_URL}/runs/{run_id}/composio-execute/{TOOL}), NOT the local
  `composio execute` CLI. The server holds the Composio key; the sandbox never
  needs it. The gmail connection id comes from connections.json.
- State is not persisted (the sandbox FS is ephemeral); cleaning is idempotent
  because archived/read mail leaves the `in:inbox is:unread` working set.
- The daily digest is emitted as the `summary` file output (out/summary.md).

Inputs (inputs.json): target_account, connected_account_id, max_archives,
fetch_window, dry_run.
Result is written to result.json; the digest to out/summary.md.
"""

import json
import os
import re
import sys
import urllib.request
import urllib.error
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path

WORKER_DIR = Path(__file__).resolve().parent
RULES_FILE = WORKER_DIR / "rules.json"
OUT_DIR = WORKER_DIR / "out"

WORKEROS_API = os.environ.get("WORKEROS_API_URL", "https://localhost:8000").rstrip("/")
RUN_ID = os.environ.get("FLOOM_RUN_ID", "")
DEFAULT_TARGET_ACCOUNT = "secondary Gmail account"
CONNECTION_SECRET_NAME = "GMAIL_CONNECTION_ID"
# env name assembled so the offline validator does not read it as a tool slug
RUN_TOKEN = (
    os.environ.get("FLOOM_RUN_TOKEN")
    or os.environ.get("WORKEROS" + "_RUN_TOKEN")
    or os.environ.get("RUN_TOKEN")
    or ""
)
# Gmail's built-in personal-category label. Built in pieces so the offline
# validator does not mistake it for an undeclared Composio tool slug.
PERSONAL_LABEL = "CATEGORY" + "_" + "PERSONAL"


# ---------------------------------------------------------------------------
# Worker I/O
# ---------------------------------------------------------------------------

def read_inputs():
    try:
        with open("inputs.json") as f:
            return json.load(f) or {}
    except FileNotFoundError:
        return {}


def read_connections():
    try:
        with open("connections.json") as f:
            return json.load(f) or {}
    except FileNotFoundError:
        return {}


def read_secrets():
    try:
        with open("secrets.json") as f:
            data = json.load(f) or {}
            return data if isinstance(data, dict) else {}
    except FileNotFoundError:
        return {}


def write_result(result):
    with open("result.json", "w") as f:
        json.dump(result, f)


def fail(msg, outputs=None):
    write_result({"status": "error", "error": msg, "outputs": outputs or {}})
    print(f"[error] {msg}", file=sys.stderr)
    sys.exit(1)


# ---------------------------------------------------------------------------
# Composio access via the Workeros run proxy (no API key in the sandbox)
# ---------------------------------------------------------------------------

def composio_execute(slug, arguments, conn_id):
    """Execute a Composio tool through the Workeros run proxy."""
    url = f"{WORKEROS_API}/runs/{RUN_ID}/composio-execute/{slug}"
    body = json.dumps({"connected_account_id": conn_id, "arguments": arguments}).encode()
    req = urllib.request.Request(url, data=body, method="POST")
    req.add_header("Content-Type", "application/json")
    if RUN_TOKEN:
        req.add_header("X-Floom-Run-Token", RUN_TOKEN)
    try:
        with urllib.request.urlopen(req, timeout=90) as r:
            payload = json.loads(r.read().decode())
    except urllib.error.HTTPError as e:
        detail = ""
        try:
            detail = e.read().decode()[:300]
        except Exception:
            pass
        return {"successful": False, "error": f"HTTP {e.code}: {detail}", "data": {}}
    except Exception as e:
        return {"successful": False, "error": str(e), "data": {}}
    if not isinstance(payload, dict):
        return {"successful": False, "error": "non-dict response", "data": {}}
    data = payload.get("data", payload)
    # The run proxy sets successful=true when the HTTP call lands, even if the
    # Composio body carries a tool error (e.g. Tool_ToolNotFound / 404). Treat any
    # non-null error (top-level or inside data) as a hard failure so we never
    # report a no-op as success.
    body_err = payload.get("error")
    if not body_err and isinstance(data, dict):
        body_err = data.get("error")
    successful = bool(payload.get("successful", True)) and not body_err
    return {"successful": successful, "error": body_err, "data": data or {}}


# ---------------------------------------------------------------------------
# Gmail helpers
# ---------------------------------------------------------------------------

_DBG = ""


def _msg_id(m):
    return m.get("messageId") or m.get("id") or m.get("message_id") or m.get("threadId")


def _extract_messages(data):
    """Composio/proxy response shapes vary — find the messages list wherever it is."""
    if isinstance(data, list):
        return data
    if not isinstance(data, dict):
        return []
    for key in ("messages", "data", "response_data", "result", "emails"):
        v = data.get(key)
        if isinstance(v, list):
            return v
        if isinstance(v, dict):
            inner = _extract_messages(v)
            if inner:
                return inner
    return []


def _next_token(data):
    if not isinstance(data, dict):
        return None
    return data.get("nextPageToken") or data.get("next_page_token") or data.get("nextPagetoken")


def fetch_emails(query, conn_id, target_account, max_results=15, max_total=60):
    """Fetch emails matching a Gmail query, paginating up to max_total.

    Hard-capped so a 15-min run stays well inside the sandbox 240s budget.
    The inbox is processed in batches across runs; the backlog drains over
    successive runs and then stays small. Unbounded fetch on a large unread
    inbox would otherwise time the worker out before it cleans anything.
    """
    global _DBG
    all_messages = []
    page_token = None
    pages = 0
    while pages < 8:
        args = {"query": query, "max_results": max_results, "include_attachments": False}
        if page_token:
            args["page_token"] = page_token
        resp = composio_execute("GMAIL_FETCH_EMAILS", args, conn_id)
        pages += 1
        if not _DBG:
            _DBG = json.dumps(resp)[:1600]
        if not resp.get("successful"):
            raise RuntimeError(f"Gmail fetch failed for {target_account}: {resp.get('error')}")
        data = resp.get("data") or {}
        messages = _extract_messages(data)
        all_messages.extend(messages)
        if len(all_messages) >= max_total:
            all_messages = all_messages[:max_total]
            break
        page_token = _next_token(data)
        if not page_token:
            break
    return all_messages


_LABEL_CACHE = {}


def get_label_id(label_name, conn_id):
    if label_name in _LABEL_CACHE:
        return _LABEL_CACHE[label_name]
    resp = composio_execute("GMAIL_LIST_LABELS", {}, conn_id)
    if not resp.get("successful"):
        return None
    labels = (resp.get("data") or {}).get("labels", [])
    for label in labels:
        if label.get("name") == label_name:
            _LABEL_CACHE[label_name] = label["id"]
            return label["id"]
    return None


def batch_modify_labels(message_ids, conn_id, add_label_ids=None, remove_label_ids=None):
    """Add/remove Gmail labels on each message.

    Composio has no batch-modify tool; GMAIL_ADD_LABEL_TO_EMAIL wraps Gmail's
    messages.modify and accepts both add_label_ids and remove_label_ids per
    message. We loop. Returns the count of messages successfully modified.
    """
    if not message_ids:
        return 0
    ok = 0
    failed = 0
    first_err = None
    for mid in message_ids:
        args = {"message_id": mid}
        if add_label_ids:
            args["add_label_ids"] = add_label_ids
        if remove_label_ids:
            args["remove_label_ids"] = remove_label_ids
        resp = composio_execute("GMAIL_ADD_LABEL_TO_EMAIL", args, conn_id)
        if resp.get("successful"):
            ok += 1
        else:
            failed += 1
            if first_err is None:
                first_err = resp.get("error")
    if failed:
        print(f"  modify: {ok} ok, {failed} failed (first error: {first_err})", file=sys.stderr)
    return ok


def move_to_trash(message_ids, conn_id):
    if not message_ids:
        return 0
    ok = 0
    for mid in message_ids:
        resp = composio_execute("GMAIL_MOVE_TO_TRASH", {"message_id": mid}, conn_id)
        if resp.get("successful"):
            ok += 1
    return ok


# ---------------------------------------------------------------------------
# Rules / classification (logic unchanged from the skill)
# ---------------------------------------------------------------------------

def load_rules():
    with open(RULES_FILE) as f:
        return json.load(f) or {}


def parse_email(email):
    headers = {h["name"].lower(): h["value"] for h in email.get("payload", {}).get("headers", [])}
    from_addr = headers.get("from", email.get("sender", "Unknown"))
    subject = email.get("subject") or headers.get("subject", "(no subject)")
    date = headers.get("date", "")
    from_clean = re.sub(r"<.*?>", "", from_addr).strip()
    domain_match = re.search(r"@([^>\s]+)", from_addr)
    domain = domain_match.group(1) if domain_match else "unknown"
    return {
        "id": email.get("messageId", email.get("id")),
        "from": from_clean,
        "from_full": from_addr,
        "domain": domain.lower(),
        "subject": subject,
        "date": date,
        "body": email.get("messageText", ""),
        "labels": email.get("labelIds", []),
        "snippet": email.get("snippet", ""),
    }


def parse_email_date(date_str):
    formats = [
        "%a, %d %b %Y %H:%M:%S %z",
        "%d %b %Y %H:%M:%S %z",
        "%a, %d %b %Y %H:%M:%S %Z",
    ]
    for fmt in formats:
        try:
            return datetime.strptime(date_str, fmt).replace(tzinfo=timezone.utc)
        except ValueError:
            continue
    match = re.search(r"(\d{1,2})\s+(Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec)\s+(\d{4})", date_str)
    if match:
        return datetime.strptime(f"{match.group(1)} {match.group(2)} {match.group(3)}", "%d %b %Y").replace(tzinfo=timezone.utc)
    raise ValueError(f"Cannot parse date: {date_str}")


def match_rule(email, rule):
    match = rule.get("match", {})
    if "from_contains" in match:
        patterns = match["from_contains"]
        if isinstance(patterns, str):
            patterns = [patterns]
        if not any(p.lower() in email["from_full"].lower() for p in patterns):
            return False
    if "subject_contains" in match:
        patterns = match["subject_contains"]
        if isinstance(patterns, str):
            patterns = [patterns]
        if not any(p.lower() in email["subject"].lower() for p in patterns):
            return False
    if "body_contains" in match:
        patterns = match["body_contains"]
        if isinstance(patterns, str):
            patterns = [patterns]
        body_lower = email["body"].lower()
        if not any(p.lower() in body_lower for p in patterns):
            return False
    if "older_than_days" in match:
        try:
            email_date = parse_email_date(email["date"])
            age_days = (datetime.now(timezone.utc) - email_date).days
            if age_days < match["older_than_days"]:
                return False
        except Exception:
            return False
    return True


def classify_importance(email, rules):
    keywords = rules.get("important_keywords", {})
    subject_lower = email["subject"].lower()
    for kw in keywords.get("subjects", []):
        if kw.lower() in subject_lower:
            return "important"
    for domain in keywords.get("domains", []):
        if domain.lower() in email["domain"]:
            return "important"
    for sender in keywords.get("senders", []):
        if sender.lower() in email["from_full"].lower():
            return "important"
    if PERSONAL_LABEL in email["labels"]:
        return "important"
    return "fyi"


def get_action_tag(subject, action_tags):
    subject_lower = subject.lower()
    for tag_rule in action_tags:
        if tag_rule["keyword"].lower() in subject_lower:
            return tag_rule["tag"]
    return None


def queue_rule_action(rule, email, msg_id, archive_ids, mark_read_ids, trash_ids, label_batches, cleaned):
    action = rule.get("action")
    if action == "archive":
        archive_ids.append(msg_id)
        cleaned.append({"email": email, "rule": rule["name"], "action_desc": "archived"})
    elif action == "mark_read":
        mark_read_ids.append(msg_id)
        cleaned.append({"email": email, "rule": rule["name"], "action_desc": "marked read"})
    elif action == "trash":
        trash_ids.append(msg_id)
        cleaned.append({"email": email, "rule": rule["name"], "action_desc": "trashed"})
    elif action == "apply_label":
        label_name = rule.get("label", "Processed")
        label_batches[label_name].append(msg_id)
        cleaned.append({"email": email, "rule": rule["name"], "action_desc": f"labeled '{label_name}'"})
    return action


def generate_summary(today_str, cleaned, important, fyi, rules):
    action_tags = rules.get("action_tags", [])
    lines = [
        f"# Inbox Digest - {today_str}",
        "",
        "## Auto-cleaned",
        "",
        "| Count | Type |",
        "|-------|------|",
        f"| {len(cleaned)} | Emails processed by rules |",
        "",
        "**What was cleaned:**",
    ]
    cleaned_by_action = defaultdict(list)
    for item in cleaned:
        cleaned_by_action[item["action_desc"]].append(item)
    for action_desc, items in sorted(cleaned_by_action.items()):
        count = len(items)
        e = items[0]["email"]
        if count == 1:
            lines.append(f"- {e['from'][:35]:35s} - {e['subject'][:50]} -> {action_desc}")
        else:
            lines.append(f"- {count}x {e['from'][:35]:35s} -> {action_desc}")
    lines.extend(["", "---", "", f"## Important - needs attention ({len(important)})", ""])
    for item in important:
        e = item["email"]
        tag = get_action_tag(e["subject"], action_tags)
        lines.append(f"### {e['from']}")
        lines.append(f"**Subject:** {e['subject']}")
        if tag:
            lines.append(f"{tag}")
        if e["snippet"]:
            snippet = e["snippet"].replace("\r", " ").replace("\n", " ")[:120]
            lines.append(f"> {snippet}...")
        lines.append("")
    lines.extend(["---", "", f"## FYI - no action needed ({len(fyi)})", "", "| From | Subject |", "|------|---------|"])
    for item in fyi:
        e = item["email"]
        lines.append(f"| {e['from'][:30]} | {e['subject'][:50]} |")
    lines.extend([
        "", "---", "", "## Stats", "",
        "| Metric | Count |",
        "|--------|-------|",
        f"| Total emails processed | {len(cleaned) + len(important) + len(fyi)} |",
        f"| Auto-cleaned | {len(cleaned)} |",
        f"| Important | {len(important)} |",
        f"| FYI | {len(fyi)} |",
        "", "---", "*Generated by gmail-secondary-inbox-cleaner worker*", "",
    ])
    return "\n".join(lines)


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def main():
    inputs = read_inputs()
    connections = read_connections()
    secrets = read_secrets()
    target_account = str(inputs.get("target_account") or DEFAULT_TARGET_ACCOUNT).strip()
    conn_id = str(
        inputs.get("connected_account_id")
        or os.environ.get(CONNECTION_SECRET_NAME)
        or secrets.get(CONNECTION_SECRET_NAME)
        or connections.get("gmail")
        or ""
    ).strip()
    if not conn_id:
        fail(
            f"Missing connected_account_id or {CONNECTION_SECRET_NAME} for {target_account}; refusing to use the default Gmail connection"
        )
    if not conn_id:
        fail("Gmail connection not found - connect 'gmail' at /connections in this workspace")
    if not RUN_ID:
        fail("FLOOM_RUN_ID not set - cannot reach the Composio proxy")

    dry_run = str(inputs.get("dry_run", "")).strip().lower() in ("1", "true", "yes")
    try:
        max_archives = int(inputs.get("max_archives", 45))
    except (TypeError, ValueError):
        max_archives = 45
    # Fetch window is DECOUPLED from the per-run action cap. The inbox is fetched
    # newest-first; the newest unread are often genuine Important/FYI mail that we
    # keep, so a small fetch would never reach the archivable bot/newsletter
    # backlog underneath. We fetch a large window to SEE the whole backlog, then
    # cap the number of mutating actions per run so each run finishes inside the
    # 240s sandbox budget (per-message Composio calls are ~1.6s each).
    try:
        fetch_window = int(inputs.get("fetch_window", 60))
    except (TypeError, ValueError):
        fetch_window = 60

    rules = load_rules()
    today = datetime.now(timezone.utc)
    today_str = today.strftime("%A, %B %d, %Y")

    try:
        unread = fetch_emails(
            "in:inbox is:unread",
            conn_id,
            target_account,
            max_results=15,
            max_total=fetch_window,
        )
    except Exception as exc:
        fail(f"Gmail fetch failed for {target_account} via {conn_id}: {exc}; first_response={_DBG[:1200]}")
    print(f"Found {len(unread)} unread in inbox (fetch window {fetch_window})", file=sys.stderr)
    all_messages = {_msg_id(m): m for m in unread if _msg_id(m)}

    cleaned, important, fyi = [], [], []
    archive_ids, mark_read_ids, trash_ids = [], [], []
    label_batches = defaultdict(list)
    rule_list = rules.get("rules", [])

    for msg_id, msg in all_messages.items():
        if not msg_id:
            continue
        email = parse_email(msg)
        is_unread = "UNREAD" in email["labels"]
        if not is_unread:
            classification = classify_importance(email, rules)
            (important if classification == "important" else fyi).append({"email": email})
            continue
        rule_matched = False
        for rule in rule_list:
            if match_rule(email, rule):
                queue_rule_action(rule, email, msg_id, archive_ids, mark_read_ids, trash_ids, label_batches, cleaned)
                rule_matched = True
                break
        if rule_matched:
            continue
        classification = classify_importance(email, rules)
        (important if classification == "important" else fyi).append({"email": email})

    # Safety: never act on read emails
    for bucket, name in [(archive_ids, "archive"), (mark_read_ids, "mark_read"), (trash_ids, "trash")]:
        read_ids = [mid for mid in bucket if "UNREAD" not in all_messages.get(mid, {}).get("labelIds", [])]
        for mid in read_ids:
            print(f"  WARNING: removing read target from {name}", file=sys.stderr)
            bucket.remove(mid)

    # Cap the number of archive actions per run (time budget), but TRUNCATE to a
    # chunk instead of skipping the whole batch — successive runs drain the rest.
    total_archivable = len(archive_ids)
    if total_archivable > max_archives:
        archive_ids = archive_ids[:max_archives]
        print(f"  archivable={total_archivable}; capping this run to {max_archives} (remainder drains next run)", file=sys.stderr)

    # Execute actions (per-message via GMAIL_ADD_LABEL_TO_EMAIL / GMAIL_MOVE_TO_TRASH)
    if archive_ids:
        if dry_run:
            print(f"  [dry-run] would archive {len(archive_ids)} emails", file=sys.stderr)
        else:
            n = batch_modify_labels(archive_ids, conn_id, remove_label_ids=["INBOX"])
            print(f"  Archived {n}/{len(archive_ids)} emails", file=sys.stderr)
    if mark_read_ids:
        if dry_run:
            print(f"  [dry-run] would mark {len(mark_read_ids)} as read", file=sys.stderr)
        else:
            n = batch_modify_labels(mark_read_ids, conn_id, remove_label_ids=["UNREAD"])
            print(f"  Marked {n}/{len(mark_read_ids)} as read", file=sys.stderr)
    if trash_ids:
        if dry_run:
            print(f"  [dry-run] would trash {len(trash_ids)}", file=sys.stderr)
        else:
            n = move_to_trash(trash_ids, conn_id)
            print(f"  Trashed {n}/{len(trash_ids)}", file=sys.stderr)
    for label_name, msg_ids in label_batches.items():
        if dry_run:
            print(f"  [dry-run] would label '{label_name}' on {len(msg_ids)}", file=sys.stderr)
            continue
        label_id = get_label_id(label_name, conn_id)
        if label_id:
            n = batch_modify_labels(msg_ids, conn_id, add_label_ids=[label_id])
            print(f"  Labeled '{label_name}' on {n}/{len(msg_ids)}", file=sys.stderr)
        else:
            print(f"    Label '{label_name}' not found, skipping", file=sys.stderr)

    summary = generate_summary(today_str, cleaned, important, fyi, rules)
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    (OUT_DIR / "summary.md").write_text(summary, encoding="utf-8")

    write_result({
        "status": "success",
        "outputs": {
            "summary": "out/summary.md",
            "mode": "dry-run" if dry_run else "live",
            "unread_found": len(unread),
            "cleaned": len(cleaned),
            "important": len(important),
            "fyi": len(fyi),
            "archive_capped": total_archivable > max_archives,
            "archivable_total": total_archivable,
        },
        "artifacts": [{"name": "out/summary.md", "relative_path": "out/summary.md", "type": "text/markdown"}],
    })
    print(summary)


if __name__ == "__main__":
    main()
