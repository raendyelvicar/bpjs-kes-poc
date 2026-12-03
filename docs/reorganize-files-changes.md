# Reorganized files and folders

**Base commit:** `560927d` (not committed yet)
**Applies to:** everyone who runs the scripts. The commands you run do not change.

## Summary

The project folder held every script, helper, generated file and leftover side by side. This change:

- moves the helper scripts that other scripts load (`env.sh`, `names.sh`, `kibana.sh`) into `lib/`;
- moves the data generator into `tools/`;
- sends every file the scripts generate to `out/` (gitignored);
- removes three tracked files that nothing used, one of which held a live Telegram bot token.

Nothing changes on the cluster: same names, same configs, same ksqlDB statements.

## New layout

```
otel-error-logs/
├── setup.sh check.sh reset.sh load-data.sh sink-config.sh     commands (unchanged)
├── telegram-connector.sh telegram-notify.sh
├── kibana-data-views.sh kibana-dashboard.sh
├── lib/      env.sh names.sh kibana.sh                       moved here
├── tools/    gen_otel_logs.py                                moved here
├── ksql/  kibana/  data/  docs/                              unchanged
├── out/      generated files (gitignored)                    new
└── .env.example  client.properties.example  CLAUDE.md  README.md
```

## What moved

| Before | After | Updated |
|---|---|---|
| `env.sh`, `names.sh`, `kibana.sh` | `lib/` | the `. ./lib/…` lines in all 9 scripts that load them |
| `gen_otel_logs.py` | `tools/gen_otel_logs.py` | `load-data.sh` calls; the script finds `data/` one folder up |

## Generated files now go to `out/`

| File | Written by | Before | After |
|---|---|---|---|
| sink connector config | `sink-config.sh` | `sink.<env>.json`, `sink.<env>.masked.json` | `out/sink.<env>.json`, `out/sink.<env>.masked.json` |
| existing connector's new config | `setup.sh` (with `EXISTING_CONNECTOR`) | `connector-config.<name>.json` | `out/connector-config.<name>.json` |
| dry-run plan | `setup.sh --dry-run` | `dry-run-<env>/` | `out/dry-run-<env>/` |
| sent log | `telegram-notify.sh` | `telegram-sent.<env>.jsonl` | `out/telegram-sent.<env>.jsonl` |
| cron log (suggested) | `kibana-data-views.sh` from cron | `kibana-data-views.log` | `out/kibana-data-views.log` |

`out/` is created when it is first needed. You can still choose your own place: `setup.sh --dry-run DIR` and
`TELEGRAM_SENT_LOG` work as before.

The dry-run `commands.sh` now loads the env file by its **absolute** path instead of `../.env.NAME`. The old relative
path only worked when the plan folder sat directly in the project folder.

## Removed

| File | What it was | Why removed |
|---|---|---|
| `telegram-sink.json` | an early hand-written Telegram connector config | not used since `telegram-connector.sh` builds the config. **It contained the bot token in `http.url`** |
| `resp.json` | an old Kafka Connect error response (certificate error) | debugging leftover |
| `data/test-one.json` | empty file | not used by any script |

Also removed locally: `__pycache__/` (an old Python cache, gitignored).

## `.gitignore`

- `out/` is ignored as a whole.
- The old root patterns (`sink.*.json`, `dry-run-*/`, `telegram-sent.*.jsonl`, `connector-config.*.json`) are kept,
  so an old copy of a script that still writes there cannot leak a password into git.
- Before, `sink.*.masked.json` was not ignored. Now it is inside `out/`, so it is ignored too. Use
  `git add -f out/sink.<env>.masked.json` if you want to commit one.

## Things to know

- **Revoke the Telegram bot token.** Removing `telegram-sink.json` does not remove the token from git history, and
  the history is on GitHub. Revoke it in @BotFather (`/revoke`) and put the new token in each `.env.*`
  (`TELEGRAM_BOT_TOKEN`). Then run `./telegram-connector.sh --env <env> setup` so the connector uses the new token.
- **Update your cron line** if it writes `kibana-data-views.log` in the project folder: point it at
  `out/kibana-data-views.log`, or keep the old path (it still works; the file is still ignored).
- **Run `telegram-notify.sh verify` with the old sent log:** before, the sent log was in the project folder. To
  verify an old log, pass it explicitly: `TELEGRAM_SENT_LOG=telegram-sent.<env>.jsonl ./telegram-notify.sh --env <env> verify`.
  On the machine where this change was made, the old local files were already moved into `out/`.
- **Old dry-run plans** moved into `out/` still use `../.env.NAME` and no longer find it. Run the dry run again to get a new plan.
- `python3 tools/gen_otel_logs.py` works from any folder now, but `--out` is still relative to where you run it.

## Verification

These checks were run on the machine where the change was made, against the `local` environment:

| Check | Result |
|---|---|
| `bash -n` on every script | no syntax errors |
| `./sink-config.sh --env local --masked` | output identical to the one made before the move |
| `python3 tools/gen_otel_logs.py --days 1 --end 2026-11-20T07:00:00` | byte-identical to the output of the old location; also works from another folder |
| `./check.sh --env nosuchenv` | the env loader in `lib/` still lists the available environments |
| `./setup.sh --env local --dry-run DIR` | ran through; `commands.sh` loads `.env.local` by absolute path |
| `./telegram-connector.sh --env local check` | reads `ksql/telegram.sql`; Connect validation: 0 errors |

Not run: `setup.sh` without dry run, `reset.sh`, `load-data.sh`, `kibana-*.sh` against Kibana, `telegram-notify.sh`.
They use the same `lib/` lines that the checks above exercised.

## Deploy

Nothing to deploy: no cluster object changes. Pull the change, then:

```bash
./check.sh --env <env>     # confirms the scripts still load their settings
```
