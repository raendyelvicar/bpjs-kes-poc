-- ksqlDB objects for the Telegram connector (TELEGRAM_SENDER=connector, see telegram-connector.sh).
-- Identical or similar errors are grouped: one Telegram block per group and time window, with the count, the first and
-- last time, one sample (message, exception, trace) and the values that differ between the errors of the group (e.g. the
-- kodefaskes in /organization/kodefaskes/{code}), instead of one block per error.
--
--   otel_logs_error  ->  otel_logs_telegram_in       filter (__WHERE__), secrets masked, 1 partition, record time = arrival time
--                    ->  otel_logs_telegram_groups   table: one row per fingerprint and window (EMIT FINAL)
--                    ->  otel_logs_telegram_groups_s the table's topic read as a stream
--                    ->  otel_logs_telegram          one HTML block per group, escaped for a JSON string; the connector reads it
--
-- Fingerprint = severity | service | environment | exception type | message | exception message, where in both messages
-- the variable parts become '#': UUIDs, hex ids of 16+ characters, URL path segments with a digit (not v1, v1.0), words
-- with 4+ digits (letters, digits, _ . - : SEP 1123R0020826V014560, file 1123R..._1787731874.json, 2026-12-03; not
-- SHA256, Int32, net8.0) and numbers, also with a unit (500, 12.5s, 30000ms, 64kb). The values taken out of the message are the group's "different values"; when the message does not contain the
-- request path (attributes http.route, url.path, Path, RequestPath, http.target), the path is added to them, so a generic
-- "An unhandled exception has occurred" lists the endpoints it happened on.
--
-- A window is sent when it is closed, and ksqlDB closes it when the first error after its end + 5 s grace arrives
-- (stream time). With steady errors that is about __GROUP_SECONDS__ s after the window; after one lone burst the group
-- waits for the next error, however late that is.
-- __SFX__, __REPLICAS__, __WHERE__ (severity / environment filter) and __GROUP_SECONDS__ are filled in by telegram-connector.sh.

-- Stage 1. SEEN_AT = when ksqlDB read the error: the windows go by arrival time, so an error with an old or skewed
-- @timestamp is not dropped as late. Passwords, tokens and keys written as key=value are masked (a connection string
-- in an exception message would otherwise reach the chat).
CREATE STREAM otel_logs_telegram_in__SFX__
  WITH (KAFKA_TOPIC = 'otel-logs-telegram-in__SFX__', VALUE_FORMAT = 'JSON', PARTITIONS = 1, REPLICAS = __REPLICAS__,
        TIMESTAMP = 'SEEN_AT') AS
SELECT
  UNIX_TIMESTAMP() AS SEEN_AT,
  `@timestamp`,
  `severity`,
  NULLIF(`service_name`, '') AS `service_name`,
  NULLIF(`environment`, '') AS `environment`,
  NULLIF(`host_name`, '') AS `host_name`,
  NULLIF(`trace_id`, '') AS `trace_id`,
  REGEXP_REPLACE(SUBSTRING(COALESCE(NULLIF(`message`, ''), '(no message)'), 1, 1000),
    '(?i)\b((?:pwd|password|passwd|secret|token|api[_-]?key|access[_-]?key)\s*=\s*)[^;,&\s''"]+', '$1***') AS `message`,
  NULLIF(`attributes`['exception_type'], '') AS `exc_type`,
  REGEXP_REPLACE(SUBSTRING(NULLIF(`attributes`['exception_message'], ''), 1, 500),
    '(?i)\b((?:pwd|password|passwd|secret|token|api[_-]?key|access[_-]?key)\s*=\s*)[^;,&\s''"]+', '$1***') AS `exc_message`,
  NULLIF(COALESCE(`attributes`['http_route'], `attributes`['url_path'], `attributes`['Path'], `attributes`['RequestPath'],
                  `attributes`['http_target']), '') AS `path`
FROM otel_logs_error__SFX__
WHERE __WHERE__
EMIT CHANGES;

-- Stage 2. The same regular expression in all three places: what it replaces in the fingerprint is what it collects as values,
-- except progress counters such as [65/100] or (3/10), which are taken out of the message before the values are collected.
CREATE TABLE otel_logs_telegram_groups__SFX__
  WITH (KAFKA_TOPIC = 'otel-logs-telegram-groups__SFX__', KEY_FORMAT = 'KAFKA', VALUE_FORMAT = 'JSON', PARTITIONS = 1,
        REPLICAS = __REPLICAS__) AS
SELECT
  CONCAT_WS('|', `severity`, COALESCE(`service_name`, ''), COALESCE(`environment`, ''), COALESCE(`exc_type`, ''),
    REGEXP_REPLACE(`message`, '[0-9a-fA-F]{8}(?:-[0-9a-fA-F]{4}){3}-[0-9a-fA-F]{12}|\b[0-9a-fA-F]{16,}\b|(?<=/)(?![vV][0-9]+(?:\.[0-9]+)*(?:[/?#\s]|$))[^/?#\s''"]*[0-9][^/?#\s''"]*|(?<![\w.-])(?=[\w.-]*[0-9][\w.-]*[0-9][\w.-]*[0-9][\w.-]*[0-9])[\w.-]*\w|(?<![\w.])[0-9]+(?:[.,][0-9]+)*(?:ms|s|m|h|d|[kmg]?b)?(?!\w|\.[0-9])', '#'),
    REGEXP_REPLACE(COALESCE(`exc_message`, ''), '[0-9a-fA-F]{8}(?:-[0-9a-fA-F]{4}){3}-[0-9a-fA-F]{12}|\b[0-9a-fA-F]{16,}\b|(?<=/)(?![vV][0-9]+(?:\.[0-9]+)*(?:[/?#\s]|$))[^/?#\s''"]*[0-9][^/?#\s''"]*|(?<![\w.-])(?=[\w.-]*[0-9][\w.-]*[0-9][\w.-]*[0-9][\w.-]*[0-9])[\w.-]*\w|(?<![\w.])[0-9]+(?:[.,][0-9]+)*(?:ms|s|m|h|d|[kmg]?b)?(?!\w|\.[0-9])', '#')
  ) AS `fp`,
  COUNT(*) AS `n`,
  EARLIEST_BY_OFFSET(`severity`) AS `severity`,
  EARLIEST_BY_OFFSET(`service_name`) AS `service_name`,
  EARLIEST_BY_OFFSET(`environment`) AS `environment`,
  EARLIEST_BY_OFFSET(`host_name`) AS `host_name`,
  COUNT_DISTINCT(`host_name`) AS `hosts`,
  MIN(`@timestamp`) AS `first_ts`,
  MAX(`@timestamp`) AS `last_ts`,
  EARLIEST_BY_OFFSET(`message`) AS `message`,
  EARLIEST_BY_OFFSET(`exc_type`) AS `exc_type`,
  EARLIEST_BY_OFFSET(`exc_message`) AS `exc_message`,
  EARLIEST_BY_OFFSET(`trace_id`) AS `trace_id`,
  COLLECT_SET(COALESCE(
    CASE WHEN `path` IS NOT NULL AND INSTR(`message`, `path`) = 0 THEN CONCAT_WS(' ', `path`,
      NULLIF(ARRAY_JOIN(REGEXP_EXTRACT_ALL('[0-9a-fA-F]{8}(?:-[0-9a-fA-F]{4}){3}-[0-9a-fA-F]{12}|\b[0-9a-fA-F]{16,}\b|(?<=/)(?![vV][0-9]+(?:\.[0-9]+)*(?:[/?#\s]|$))[^/?#\s''"]*[0-9][^/?#\s''"]*|(?<![\w.-])(?=[\w.-]*[0-9][\w.-]*[0-9][\w.-]*[0-9][\w.-]*[0-9])[\w.-]*\w|(?<![\w.])[0-9]+(?:[.,][0-9]+)*(?:ms|s|m|h|d|[kmg]?b)?(?!\w|\.[0-9])', REGEXP_REPLACE(`message`, '[\[(][0-9]+/[0-9]+[\])]', '')), ' '), ''))
    ELSE ARRAY_JOIN(REGEXP_EXTRACT_ALL('[0-9a-fA-F]{8}(?:-[0-9a-fA-F]{4}){3}-[0-9a-fA-F]{12}|\b[0-9a-fA-F]{16,}\b|(?<=/)(?![vV][0-9]+(?:\.[0-9]+)*(?:[/?#\s]|$))[^/?#\s''"]*[0-9][^/?#\s''"]*|(?<![\w.-])(?=[\w.-]*[0-9][\w.-]*[0-9][\w.-]*[0-9][\w.-]*[0-9])[\w.-]*\w|(?<![\w.])[0-9]+(?:[.,][0-9]+)*(?:ms|s|m|h|d|[kmg]?b)?(?!\w|\.[0-9])', REGEXP_REPLACE(`message`, '[\[(][0-9]+/[0-9]+[\])]', '')), ' ')
    END, '')) AS `params`
FROM otel_logs_telegram_in__SFX__
-- RETENTION: the window store must keep a closed window until the next error arrives, because that error is what emits
-- it (EMIT FINAL). Without it the store keeps only SIZE + GRACE and drops the window before emitting it: a group whose
-- next error came more than ~65 s later was lost (seen on local). 7 days = the longest quiet gap a group survives.
WINDOW TUMBLING (SIZE __GROUP_SECONDS__ SECONDS, RETENTION 7 DAYS, GRACE PERIOD 5 SECONDS)
GROUP BY CONCAT_WS('|', `severity`, COALESCE(`service_name`, ''), COALESCE(`environment`, ''), COALESCE(`exc_type`, ''),
    REGEXP_REPLACE(`message`, '[0-9a-fA-F]{8}(?:-[0-9a-fA-F]{4}){3}-[0-9a-fA-F]{12}|\b[0-9a-fA-F]{16,}\b|(?<=/)(?![vV][0-9]+(?:\.[0-9]+)*(?:[/?#\s]|$))[^/?#\s''"]*[0-9][^/?#\s''"]*|(?<![\w.-])(?=[\w.-]*[0-9][\w.-]*[0-9][\w.-]*[0-9][\w.-]*[0-9])[\w.-]*\w|(?<![\w.])[0-9]+(?:[.,][0-9]+)*(?:ms|s|m|h|d|[kmg]?b)?(?!\w|\.[0-9])', '#'),
    REGEXP_REPLACE(COALESCE(`exc_message`, ''), '[0-9a-fA-F]{8}(?:-[0-9a-fA-F]{4}){3}-[0-9a-fA-F]{12}|\b[0-9a-fA-F]{16,}\b|(?<=/)(?![vV][0-9]+(?:\.[0-9]+)*(?:[/?#\s]|$))[^/?#\s''"]*[0-9][^/?#\s''"]*|(?<![\w.-])(?=[\w.-]*[0-9][\w.-]*[0-9][\w.-]*[0-9][\w.-]*[0-9])[\w.-]*\w|(?<![\w.])[0-9]+(?:[.,][0-9]+)*(?:ms|s|m|h|d|[kmg]?b)?(?!\w|\.[0-9])', '#'))
EMIT FINAL;

-- Stage 3. The table's topic as a stream (no key columns: the windowed key is not needed, and without it the Telegram
-- stream below stays unwindowed, so telegram-connector.sh test can INSERT into it).
CREATE STREAM otel_logs_telegram_groups_s__SFX__ (
  `n` BIGINT, `severity` VARCHAR, `service_name` VARCHAR, `environment` VARCHAR, `host_name` VARCHAR, `hosts` BIGINT,
  `first_ts` BIGINT, `last_ts` BIGINT, `message` VARCHAR, `exc_type` VARCHAR, `exc_message` VARCHAR, `trace_id` VARCHAR,
  `params` ARRAY<VARCHAR>
) WITH (KAFKA_TOPIC = 'otel-logs-telegram-groups__SFX__', VALUE_FORMAT = 'JSON');

-- Stage 4. One block per group. The connector batches up to 3 records into one sendMessage request:
--   batch.prefix {"chat_id": ..., "parse_mode": "HTML", "text": "   + records joined by \n\n +   batch.suffix "}
-- so every record must be valid inside a JSON string: backslash, quote and control characters are escaped below.
-- Cuts (service/host 80, message 300, exception 120 + 200, 6 values of 60) keep 3 blocks under Telegram's 4096 characters.
CREATE STREAM otel_logs_telegram__SFX__
  WITH (KAFKA_TOPIC = 'otel-logs-telegram__SFX__', VALUE_FORMAT = 'KAFKA', PARTITIONS = 1, REPLICAS = __REPLICAS__) AS
SELECT
  REPLACE(REPLACE(REPLACE(REPLACE(REPLACE(REGEXP_REPLACE(REPLACE(
    CONCAT(
      CASE WHEN `severity` = 'FATAL' THEN '🟥 <b>FATAL</b>' ELSE '🟧 <b>ERROR</b>' END,
      CASE WHEN `n` > 1 THEN CONCAT(' <b>×', CAST(`n` AS VARCHAR), '</b>') ELSE '' END,
      ' · <b>', REPLACE(REPLACE(REPLACE(SUBSTRING(COALESCE(`service_name`, 'unknown service'), 1, 80), '&', '&amp;'), '<', '&lt;'), '>', '&gt;'), '</b>',
      CASE WHEN `environment` IS NULL THEN '' ELSE CONCAT(' · ', REPLACE(REPLACE(REPLACE(SUBSTRING(`environment`, 1, 40), '&', '&amp;'), '<', '&lt;'), '>', '&gt;')) END,
      CHR(10), '<code>', TIMESTAMPTOSTRING(`first_ts`, 'yyyy-MM-dd HH:mm:ss', 'UTC'),
      CASE WHEN `last_ts` - `first_ts` >= 1000 THEN CONCAT(' → ', TIMESTAMPTOSTRING(`last_ts`, 'HH:mm:ss', 'UTC')) ELSE '' END, ' UTC</code>',
      CASE WHEN `host_name` IS NULL THEN '' ELSE CONCAT(' · ', REPLACE(REPLACE(REPLACE(SUBSTRING(`host_name`, 1, 80), '&', '&amp;'), '<', '&lt;'), '>', '&gt;'),
        CASE WHEN `hosts` > 1 THEN CONCAT(' +', CAST(`hosts` - 1 AS VARCHAR), ' more') ELSE '' END) END,
      CHR(10), REPLACE(REPLACE(REPLACE(SUBSTRING(`message`, 1, 300), '&', '&amp;'), '<', '&lt;'), '>', '&gt;'),
      CASE WHEN `exc_type` IS NULL AND `exc_message` IS NULL THEN ''
           ELSE CONCAT(CHR(10), '<i>', REPLACE(REPLACE(REPLACE(SUBSTRING(COALESCE(`exc_type`, 'exception'), 1, 120), '&', '&amp;'), '<', '&lt;'), '>', '&gt;'),
                       '</i>: ', REPLACE(REPLACE(REPLACE(SUBSTRING(COALESCE(`exc_message`, ''), 1, 200), '&', '&amp;'), '<', '&lt;'), '>', '&gt;')) END,
      CASE WHEN ARRAY_LENGTH(FILTER(`params`, p => p IS NOT NULL AND p <> '')) > 1 THEN CONCAT(CHR(10),
        CAST(ARRAY_LENGTH(FILTER(`params`, p => p IS NOT NULL AND p <> '')) AS VARCHAR), ' different: ',
        -- SLICE returns null when its end is past the array's end: hence LEAST(6, length).
        ARRAY_JOIN(TRANSFORM(SLICE(FILTER(`params`, p => p IS NOT NULL AND p <> ''), 1,
          LEAST(6, ARRAY_LENGTH(FILTER(`params`, p => p IS NOT NULL AND p <> '')))),
          p => CONCAT('<code>', REPLACE(REPLACE(REPLACE(SUBSTRING(p, 1, 60), '&', '&amp;'), '<', '&lt;'), '>', '&gt;'), '</code>')), ', '),
        CASE WHEN ARRAY_LENGTH(FILTER(`params`, p => p IS NOT NULL AND p <> '')) > 6
             THEN CONCAT(', … +', CAST(ARRAY_LENGTH(FILTER(`params`, p => p IS NOT NULL AND p <> '')) - 6 AS VARCHAR)) ELSE '' END) ELSE '' END,
      CASE WHEN `trace_id` IS NULL THEN '' ELSE CONCAT(CHR(10), 'trace <code>', REPLACE(REPLACE(REPLACE(SUBSTRING(`trace_id`, 1, 64), '&', '&amp;'), '<', '&lt;'), '>', '&gt;'), '</code>',
        CASE WHEN `n` > 1 THEN ' (first)' ELSE '' END) END
    ),
    -- JSON string escaping: backslash first, then quote, the control characters JSON names, and any other control character.
    '\', '\\'), '[\x00-\x08\x0B\x0C\x0E-\x1F]', ''), '"', '\"'), CHR(13), '\r'), CHR(9), '\t'), CHR(10), '\n'), CHR(8), '') AS `text`
FROM otel_logs_telegram_groups_s__SFX__
EMIT CHANGES;
