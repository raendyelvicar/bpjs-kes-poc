-- ksqlDB stream for the Telegram connector (TELEGRAM_SENDER=connector, see telegram-connector.sh).
-- One record per ERROR/FATAL document: an HTML block for Telegram, already escaped for a JSON string.
-- The connector batches up to 4 records into one sendMessage request:
--   batch.prefix {"chat_id": ..., "parse_mode": "HTML", "text": "   + records joined by \n\n +   batch.suffix "}
-- so every record must be valid inside a JSON string: backslash, quote and control characters are escaped below.
-- The text is cut (message 300, exception 120 + 200 characters), so 4 blocks stay under Telegram's 4096-character limit.
-- __SFX__, __PARTITIONS__, __REPLICAS__ and __WHERE__ (severity / environment filter) are filled in by telegram-connector.sh.
CREATE OR REPLACE STREAM otel_logs_telegram__SFX__
  WITH (KAFKA_TOPIC = 'otel-logs-telegram__SFX__', VALUE_FORMAT = 'KAFKA', PARTITIONS = __PARTITIONS__, REPLICAS = __REPLICAS__) AS
SELECT
  REPLACE(REPLACE(REPLACE(REPLACE(REPLACE(REGEXP_REPLACE(REPLACE(
    CONCAT(
      CASE WHEN `severity` = 'FATAL' THEN '🟥 <b>FATAL</b>' ELSE '🟧 <b>ERROR</b>' END,
      ' · <b>', REPLACE(REPLACE(REPLACE(COALESCE(`service_name`, 'unknown service'), '&', '&amp;'), '<', '&lt;'), '>', '&gt;'), '</b>',
      CASE WHEN `environment` IS NULL THEN '' ELSE CONCAT(' · ', REPLACE(REPLACE(REPLACE(`environment`, '&', '&amp;'), '<', '&lt;'), '>', '&gt;')) END,
      CHR(10), '<code>', TIMESTAMPTOSTRING(`@timestamp`, 'yyyy-MM-dd HH:mm:ss', 'UTC'), ' UTC</code>',
      CASE WHEN `host_name` IS NULL THEN '' ELSE CONCAT(' · ', REPLACE(REPLACE(REPLACE(`host_name`, '&', '&amp;'), '<', '&lt;'), '>', '&gt;')) END,
      CHR(10), REPLACE(REPLACE(REPLACE(SUBSTRING(COALESCE(`message`, '(no message)'), 1, 300), '&', '&amp;'), '<', '&lt;'), '>', '&gt;'),
      CASE WHEN `attributes`['exception_type'] IS NULL AND `attributes`['exception_message'] IS NULL THEN ''
           ELSE CONCAT(CHR(10), '<i>', REPLACE(REPLACE(REPLACE(SUBSTRING(COALESCE(`attributes`['exception_type'], 'exception'), 1, 120), '&', '&amp;'), '<', '&lt;'), '>', '&gt;'),
                       '</i>: ', REPLACE(REPLACE(REPLACE(SUBSTRING(COALESCE(`attributes`['exception_message'], ''), 1, 200), '&', '&amp;'), '<', '&lt;'), '>', '&gt;')) END,
      CASE WHEN `trace_id` IS NULL OR `trace_id` = '' THEN '' ELSE CONCAT(CHR(10), 'trace <code>', `trace_id`, '</code>') END
    ),
    -- JSON string escaping: backslash first, then quote, the control characters JSON names, and any other control character.
    '\', '\\'), '[\x00-\x08\x0B\x0C\x0E-\x1F]', ''), '"', '\"'), CHR(13), '\r'), CHR(9), '\t'), CHR(10), '\n'), CHR(8), '') AS `text`
FROM otel_logs_error__SFX__
WHERE __WHERE__
EMIT CHANGES;
