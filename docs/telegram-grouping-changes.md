# Telegram alerts: better grouping of similar errors

**Files changed:** `ksql/telegram.sql`, `README.md` (not committed yet; base commit `3d9255a`)
**Applies to:** `TELEGRAM_SENDER=connector` (the ksqlDB + Kafka Connect path). `telegram-notify.sh` is not affected.

## Summary

Commit `3d9255a` added grouping to the Telegram alerts. Errors that look alike are sent as one Telegram block per
`TELEGRAM_GROUP_SECONDS` window. The block shows a count, the first and last time, one sample error, and the values
that differ between the errors in the group.

This change fixes two gaps in that grouping:

1. **Ids that mix letters and digits were not grouped.** SEP numbers (`1123R0020826V014560`), file names
   (`1123R..._1787731874.json`) and dates (`2026-12-03`) stayed in the message as they were. Each SEP or file therefore
   produced its own group and its own Telegram block, which is the flood the grouping was meant to prevent.
2. **Progress counters showed up as "different values".** A message like `Processing [65/100] ...` listed `65` and
   `100]` as values in the block.

## How grouping works (short recap)

Each error gets a **fingerprint**:

```
severity | service | environment | exception type | message* | exception message*
```

`*` means the variable parts are replaced with `#`. Errors with the same fingerprint in the same window become one
group. The parts that were replaced are collected as the group's **different values**.

The same regular expression is used in three places in `ksql/telegram.sql` (stage 2):

| Place | Purpose |
|---|---|
| `SELECT ... AS fp` | the fingerprint column |
| `GROUP BY ...` | the grouping key (must be identical to `fp`) |
| `COLLECT_SET(REGEXP_EXTRACT_ALL(...)) AS params` | the "N different: …" values in the block |

## Change 1: new rule for words with 4 or more digits

One new alternative is added to the regex, before the plain-number rule:

```regex
(?<![\w.-])(?=[\w.-]*[0-9][\w.-]*[0-9][\w.-]*[0-9][\w.-]*[0-9])[\w.-]*\w
```

How to read it: a whole "word" made of letters, digits, `_`, `.` and `-` that contains **at least 4 digits** is
treated as one variable value. The word must not end in `.` or `-`, so trailing punctuation is not captured.

The full set of rules is now:

| Rule | Example | Status |
|---|---|---|
| UUID | `3f2a9c1e-…-…` | unchanged |
| Hex id, 16+ characters | trace or span ids, hashes | unchanged |
| URL path segment that contains a digit (not `v1`, `v1.0`) | `/kodefaskes/0123R001` | unchanged |
| **Word with 4+ digits** | `1123R0020826V014560`, `file_1787731874.json`, `2026-12-03` | **new** |
| Number, optionally with a unit | `500`, `12.5s`, `30000ms`, `64kb` | unchanged |

Words with fewer than 4 digits are kept, so type and version names still keep groups apart:
`SHA256`, `Int32`, `net8.0`.

## Change 2: progress counters are left out of the values

Before the values are collected, counters such as `[65/100]` or `(3/10)` are removed from the message:

```sql
REGEXP_REPLACE(`message`, '[\[(][0-9]+/[0-9]+[\])]', '')
```

This applies **only to `params`**. The fingerprint is unchanged: `[65/100]` and `[66/100]` both become `[#/#`, so
they were already in the same group. They just no longer fill the "different" list. The closing bracket is lost
because the path-segment rule matches `100]` after the `/`. This is harmless for grouping, and it is why the old
values showed `100]`.

## Before / after

These results come from running the old and new regexes on sample messages:

| Message | Fingerprint before | Fingerprint after | Values before | Values after |
|---|---|---|---|---|
| `Gagal insert SEP 1123R0020826V014560 ke VClaim` | unchanged (one group per SEP) | `Gagal insert SEP # ke VClaim` | – | `1123R0020826V014560` |
| `File 1123R0020826V014560_1787731874.json tidak ditemukan` | unchanged (one group per file) | `File # tidak ditemukan` | – | `1123R…_1787731874.json` |
| `Upload failed for 2026-12-03 batch` | `… #-#-# batch` | `… # batch` | `2026`, `12`, `03` | `2026-12-03` |
| `Processing [65/100] failed for kodefaskes 0123R001` | `… kodefaskes 0123R001` | `… kodefaskes #` | `65`, `100]` | `0123R001` |
| `Retry (3/10) after 30000ms` | `Retry (#/# after #` | same | `3`, `10)`, `30000ms` | `30000ms` |
| `Checksum SHA256 mismatch, expected Int32 on net8.0` | no change | no change | – | – |

In Telegram, 9 failed SEP inserts in one window now arrive as one block:

```
🟧 ERROR ×9 · vclaim-api · prod
2026-12-03 08:15:02 → 08:15:57 UTC · pod-a
Gagal insert SEP 1123R0020826V014560 ke VClaim
9 different: 1123R0020826V014560, 0301R0011225V000123, … +3
```

Before, the same 9 errors arrived as 9 separate blocks.

## Things to know

- **Some errors now merge that used to be separate.** Any word with 4+ digits counts as variable: a build number,
  `release-2026`, `10.0.0.1`. If two different problems differ only in such a word, they now share a block. The
  sample (the first error) is shown, and the other words appear under "different".
- **The values are per error, not per token.** Each entry in "N different" is all the values of one error joined by
  spaces, e.g. `0123R001 3000ms`.
- **Keep the three copies of the regex identical.** If `fp` and `GROUP BY` differ, ksqlDB fails the query. If
  `params` differs, the "different" list stops matching what was grouped.

## Deploy

The change is only in the ksqlDB queries. The connector config does not change.

```bash
./telegram-connector.sh --env dev setup     # recreates the stages of ksql/telegram.sql
./telegram-connector.sh --env dev test      # sends a test block
```

`setup` drops and recreates the stages. Windows that are still open at that moment are lost, so at most one window
of grouped alerts (`TELEGRAM_GROUP_SECONDS`, default 60 s) is not sent. Do it per environment (`local`, `dev`,
`staging`).
