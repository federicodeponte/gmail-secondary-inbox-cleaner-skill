---
name: gmail-secondary-inbox-cleaner
description: Install, configure, share, or adapt a reusable Floom worker that cleans and classifies a non-primary Gmail inbox. Use when the user wants a secondary Gmail inbox cleaner, an inbox triage worker template, a Floom worker share package, or a skills.sh/Floom Skills package for Gmail cleanup automation.
---

# Gmail Secondary Inbox Cleaner

Use this skill to install or adapt the bundled Floom worker template in
`assets/worker-template/`.

## What It Does

The worker fetches unread Gmail messages, applies rule-based cleanup, and emits
an `out/summary.md` digest with important and FYI messages. It refuses to run
without an explicit Gmail connection id, so it cannot silently fall back to the
wrong default Gmail account.

## Install In Floom

1. Copy `assets/worker-template/` to a working directory.
2. Connect the target Gmail account in Floom.
3. Set `GMAIL_CONNECTION_ID` to that Gmail connection id, or pass
   `connected_account_id` at run time.
4. Optionally edit `rules.json` for user-specific cleanup rules.
5. Validate and push:

```bash
npx -y @floomhq/floom workers validate /path/to/worker-template
npx -y @floomhq/floom workers push /path/to/worker-template
```

6. Run a dry-run before enabling live cleanup:

```bash
npx -y @floomhq/floom run gmail-secondary-inbox-cleaner \
  --input dry_run=true \
  --input target_account=team@example.com \
  --input connected_account_id=<gmail_connection_id> \
  --json
```

## Share

Create a Floom worker share URL:

```bash
npx -y @floomhq/floom workers share gmail-secondary-inbox-cleaner --json
```

For skills.sh-style sharing, publish this skill folder in a GitHub repository.
Installers can then use:

```bash
skills add <owner>/<repo> --skill gmail-secondary-inbox-cleaner
```

## Guardrails

- Never use a default Gmail connection for secondary inbox cleanup.
- Keep `dry_run=true` for first verification.
- Do not include private Gmail connection ids, personal rules, or workspace
  secrets in published packages.
