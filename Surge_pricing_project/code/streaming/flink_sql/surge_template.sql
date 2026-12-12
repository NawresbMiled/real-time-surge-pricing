SET 'table.local-time-zone' = 'UTC';
SET 'execution.checkpointing.interval' = '10 s';
SET 'table.exec.source.idle-timeout' = '10 s';
SET 'pipeline.auto-watermark-interval' = '10 ms';
SET 'pipeline.name' = 'surge-wm__WM__';

CREATE TABLE trip_events (
  `type` STRING,
  `zone` INT,
  `ts` BIGINT,
  event_time AS TO_TIMESTAMP_LTZ(`ts`, 3),
  WATERMARK FOR event_time AS event_time - INTERVAL '__WM__' SECOND
) WITH (
  'connector' = 'kafka',
  'topic' = 'trip-events',
  'properties.bootstrap.servers' = 'kafka:19092',
  'properties.group.id' = 'flink-wm__WM__',
  'scan.startup.mode' = 'latest-offset',
  'format' = 'json'
);

CREATE TABLE surge_prices (
  `zone` INT,
  window_start TIMESTAMP(3),
  demand BIGINT,
  supply BIGINT,
  surge DOUBLE
) WITH (
  'connector' = 'kafka',
  'topic' = '__TOPIC__',
  'properties.bootstrap.servers' = 'kafka:19092',
  'format' = 'json'
);

INSERT INTO surge_prices
SELECT
  `zone`,
  window_start,
  demand,
  supply,
  ROUND(LEAST(3.0E0, GREATEST(1.0E0,
    1 + 0.5E0 * (CAST(demand AS DOUBLE) / CAST(GREATEST(supply, 1) AS DOUBLE) - 1))), 2) AS surge
FROM (
  SELECT
    `zone`,
    window_start,
    COUNT(*) FILTER (WHERE `type` = 'request') AS demand,
    COUNT(*) FILTER (WHERE `type` = 'pickup') AS supply
  FROM TABLE(TUMBLE(TABLE trip_events, DESCRIPTOR(event_time), INTERVAL '1' MINUTE))
  GROUP BY `zone`, window_start, window_end
);