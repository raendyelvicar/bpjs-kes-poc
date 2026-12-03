# How `ksql/telegram.sql` works

`ksql/telegram.sql` turns error logs into Telegram alerts. It does not send one alert per error. Errors that look
alike are grouped into one alert per time window, with:

- how many errors there were,
- the first and last time they happened,
- one sample error,
- the values that differed between them.

It is used when `TELEGRAM_SENDER=connector`. `telegram-connector.sh setup` (also called by `setup.sh`) creates it
on ksqlDB, and an HTTP sink connector posts the result to Telegram.

## Overview

```mermaid
flowchart LR
    A[otel_logs_error<br/>stream] -->|filter, clean, mask| B[otel_logs_telegram_in<br/>stream]
    B -->|fingerprint + window<br/>EMIT FINAL| C[otel_logs_telegram_groups<br/>table]
    C -->|same topic,<br/>read as stream| D[otel_logs_telegram_groups_s<br/>stream]
    D -->|HTML + JSON escape| E[otel_logs_telegram<br/>stream / topic]
    E --> F[HTTP sink connector] --> G((Telegram<br/>sendMessage))
```

Every name gets `NAME_SUFFIX` at the end (e.g. `otel_logs_telegram_dev`).

| Stage | Object | Kafka topic | One record = |
|---|---|---|---|
| input | `otel_logs_error` (made by `ksql/otel-logs.sql`) | `otel-logs-error` | one ERROR/FATAL log line |
| 1 | `otel_logs_telegram_in` | `otel-logs-telegram-in` | one error, filtered and cleaned |
| 2 | `otel_logs_telegram_groups` | `otel-logs-telegram-groups` | one group (fingerprint × window) |
| 3 | `otel_logs_telegram_groups_s` | same topic as stage 2 | the same group, as a plain stream |
| 4 | `otel_logs_telegram` | `otel-logs-telegram` | one Telegram text block |

Every stage has **1 partition**. This keeps alerts in order, and lets the connector batch them. It also makes every
error move the window clock forward (see [When a group is sent](#when-a-group-is-sent)).

## Placeholders

The SQL file is a template. `telegram-connector.sh` fills in these placeholders before it sends the file to ksqlDB:

| Placeholder | Filled with | From |
|---|---|---|
| `__SFX__` | name suffix, e.g. `_dev` | `NAME_SUFFIX` |
| `__REPLICAS__` | topic replication factor | env file |
| `__GROUP_SECONDS__` | window size in seconds, default `60` | `TELEGRAM_GROUP_SECONDS` |
| `__WHERE__` | `` `severity` IN ('ERROR','FATAL') `` or `` `severity` = 'FATAL' ``, plus `` AND `environment` IN (...) `` | `TELEGRAM_MIN_SEVERITY`, `TELEGRAM_ENVIRONMENTS` |

---

## Stage 1: `otel_logs_telegram_in` (filter and clean)

Reads every error from `otel_logs_error` and does the following:

| Step | What | Why |
|---|---|---|
| Filter | `WHERE __WHERE__` | only the severities and environments you want alerts for |
| Arrival time | `SEEN_AT = UNIX_TIMESTAMP()`, used as the record time (`TIMESTAMP = 'SEEN_AT'`) | windows follow when ksqlDB *read* the error, so an error with an old or skewed `@timestamp` is not dropped as late. `@timestamp` is kept for display |
| Empty → NULL | `NULLIF(x, '')` on service, environment, host, trace id | later `IS NULL` / `COALESCE` checks work the same for missing and empty values |
| Cut | message to 1000 characters (`(no message)` if empty), exception message to 500 | keeps records small |
| Mask secrets | `password=…`, `pwd=…`, `passwd=…`, `secret=…`, `token=…`, `api_key=…`, `access_key=…` → `***` | a connection string inside an exception must not reach the chat |
| Request path | first non-empty one of `http_route`, `url_path`, `Path`, `RequestPath`, `http_target` | used in stage 2 when the message itself does not say which endpoint failed |

Example of masking:

```
Login failed: Server=db;User Id=app;Password=S3cret!;   →   Login failed: Server=db;User Id=app;Password=***;
```

Only `key=value` forms are masked. A secret written any other way still gets through.

---

## Stage 2: `otel_logs_telegram_groups` (group errors)

This is the core of the file. It is a **windowed table**: one row per fingerprint per time window.

### 2a. Fingerprint

Errors that share a fingerprint form one group. The fingerprint joins six fields with `|`:

```
severity | service | environment | exception type | message* | exception message*
```

`*` means the variable parts are replaced with `#`. One regular expression finds them. It has five rules, tried in this
order:

| # | Rule | Example | Kept as is |
|---|---|---|---|
| 1 | UUID | `3f2a9c1e-7b4d-4e2a-9c1e-7b4d4e2a9c1e` | |
| 2 | hex id of 16+ characters | `4bf92f3577b34da6a3ce929d0e0e4736` | |
| 3 | URL path segment containing a digit | `/kodefaskes/`**`0123R001`** | `/api/v1/`, `/v1.0/` |
| 4 | word with 4+ digits (letters, digits, `_ . -`) | `1123R0020826V014560`, `file_1787731874.json`, `2026-12-03` | `SHA256`, `Int32`, `net8.0` |
| 5 | number, optionally with a unit | `500`, `12.5s`, `30000ms`, `64kb` | |

Example: these two errors get the same fingerprint, so they become one group:

```
GET /organization/kodefaskes/0123R001 failed after 3000ms
GET /organization/kodefaskes/0456X002 failed after 2900ms
        ↓
GET /organization/kodefaskes/# failed after #
```

### 2b. Window

```sql
WINDOW TUMBLING (SIZE __GROUP_SECONDS__ SECONDS, RETENTION 7 DAYS, GRACE PERIOD 5 SECONDS)
```

- **Tumbling:** fixed windows that don't overlap, e.g. 08:15:00–08:16:00, 08:16:00–08:17:00.
- **Grace 5 s:** an error up to 5 s after the window's end can still join the window.
- **Retention 7 days:** see [When a group is sent](#when-a-group-is-sent).

### 2c. What each group keeps

| Column | Function | Meaning |
|---|---|---|
| `n` | `COUNT(*)` | number of errors in the group |
| `severity`, `service_name`, `environment`, `host_name`, `message`, `exc_type`, `exc_message`, `trace_id` | `EARLIEST_BY_OFFSET` | taken from the **first** error: the sample shown in Telegram |
| `hosts` | `COUNT_DISTINCT(host_name)` | how many hosts the errors came from |
| `first_ts`, `last_ts` | `MIN` / `MAX` of `@timestamp` | when the first and the last error happened |
| `params` | `COLLECT_SET(...)` | the "different values" |

### 2d. How `params` is built

For each error in the group:

1. Progress counters like `[65/100]` or `(3/10)` are removed from the message, so they don't appear as values.
2. `REGEXP_EXTRACT_ALL` with the **same regex** as the fingerprint collects what was replaced with `#`. The matches are
   joined with spaces into one string, e.g. `0123R001 3000ms`.
3. If the error has a request path that is **not** in its message, the path goes in front. Then a generic message
   such as `An unhandled exception has occurred` still shows which endpoints it happened on.
4. `COLLECT_SET` keeps each distinct string once.

Each entry is **one error's** values together, not one entry per token.

The regex is written out three times: in `SELECT ... AS fp`, in `GROUP BY`, and in `params`. All three must stay
identical. If `fp` and `GROUP BY` differ, ksqlDB rejects the query. If `params` differs, the "different" list no
longer matches what was grouped.

### 2e. `EMIT FINAL`

The table writes a row **once, when its window closes**. It does not update the row with each new error. So each
group produces exactly one Telegram block.

---

## When a group is sent

ksqlDB does not close windows on a timer. It closes a window when **stream time** (the newest record time it has
seen) passes *window end + 5 s grace*. Stream time only moves forward when a new error arrives.

```
window 08:15:00–08:16:00          grace until 08:16:05
|------ errors A, A, B, A --------|.....|
                                         ↑ next error arrives at 08:16:20 (any fingerprint)
                                           → groups A (×3) and B (×1) are emitted
```

What this means in practice:

- **With steady errors,** a group is sent about `TELEGRAM_GROUP_SECONDS` + 5 s after its window starts.
- **After a single burst with nothing following,** the group waits until the next error arrives, however late that
  is. Any error that passes the filter will do, from any service.
- **Why `RETENTION 7 DAYS`:** without it, ksqlDB keeps a window only for SIZE + GRACE and drops it before anything
  closes it, so the group is lost without any error. This was seen locally whenever the next error came more than
  ~65 s later. With it, a closed window survives a quiet period of up to 7 days.
- Because every stage has one partition, every error moves the clock for every group.

---

## Stage 3: `otel_logs_telegram_groups_s` (table as a stream)

```sql
CREATE STREAM otel_logs_telegram_groups_s (...) WITH (KAFKA_TOPIC = 'otel-logs-telegram-groups', ...);
```

This doesn't copy any data. It declares a plain stream over the table's topic, with only the value columns and no
windowed key. That gives two benefits:

- Stage 4 is a simple stream, with no window to carry along.
- `telegram-connector.sh test` can `INSERT` a fake group here and check the formatting without producing real errors.

---

## Stage 4: `otel_logs_telegram` (build the text)

This produces one string per group, in the topic's raw value (`VALUE_FORMAT = 'KAFKA'`). It is written in Telegram's
HTML format:

| Line | Content | Shown when |
|---|---|---|
| 1 | `🟥 FATAL` or `🟧 ERROR`, `×n`, **service**, environment | `×n` only if n > 1; environment if present |
| 2 | `first_ts` → `last_ts` UTC, host, `+N more` | `→ last_ts` if ≥ 1 s apart; `+N more` if several hosts |
| 3 | sample message (up to 300 characters) | always |
| 4 | *exception type*: exception message (up to 120 + 200 characters) | if either is present |
| 5 | `N different: v1, v2, … +K` (up to 6 values, up to 60 characters each) | if there are 2 or more non-empty values |
| 6 | `trace <id>`, plus `(first)` if n > 1 | if a trace id is present |

Two kinds of escaping:

1. **HTML:** every value that comes from a log has `&`, `<`, `>` escaped, because the message is sent with
   `parse_mode: HTML`. A `<` in an error message would otherwise break the message.
2. **JSON string:** the whole text is escaped as a JSON string: backslash first, then other control characters are
   removed, then `"`, `\r`, `\t`, `\n`. This is needed because the connector does not build JSON itself. It pastes the
   records directly between a fixed prefix and suffix:

```
{"chat_id":"…","parse_mode":"HTML","disable_web_page_preview":true,"text":"<record 1>\n\n<record 2>\n\n<record 3>"}
└──────────────────────── batch.prefix ─────────────────────────────────┘ └─ up to 3 records ──────────────┘└ suffix
```

The cuts (80 / 300 / 120 + 200 / 6 × 60 characters) keep 3 blocks under Telegram's limit of 4096 characters per
message.

### Example result (as shown in Telegram)

> 🟧 **ERROR ×9** · **vclaim-api** · prod
> `2026-12-03 08:15:02 → 08:15:57 UTC` · pod-a +2 more
> Gagal insert SEP 1123R0020826V014560 ke VClaim
> *HttpRequestException*: Response status code does not indicate success: 500
> 9 different: `1123R0020826V014560`, `0301R0011225V000123`, `0123R0011225V000456`, … +6
> trace `4bf92f3577b34da6a3ce929d0e0e4736` (first)

---

## After stage 4: the connector

`telegram-connector.sh` creates an HTTP sink (Aiven or Confluent) that reads `otel-logs-telegram`:

- Starts at the end of the topic, so there's no backlog of old alerts.
- Sends up to 3 records per `sendMessage` request (`batch.max.size = 3`).
- If Telegram answers 429 (too many requests), it retries the batch 30 s later instead of failing.

## Operating notes

| Topic | Note |
|---|---|
| Recreate | `./telegram-connector.sh --env <env> setup` drops and recreates all stages (a windowed table can't be changed with `CREATE OR REPLACE`). Topics are kept. Windows that are open at that moment are lost |
| Validate | `./telegram-connector.sh --env <env> check` shows what would be created, without changing anything |
| Test | `./telegram-connector.sh --env <env> test` sends a test block |
| Silent group | If a block is missing, check whether any later error has arrived. Without one, the window has not closed yet |
| Over-grouping | Any word with 4+ digits counts as variable, so two different problems that differ only in such a word share one block |
| Changes | When changing this file, also update the change documents in `docs/` (see `CLAUDE.md`) |
