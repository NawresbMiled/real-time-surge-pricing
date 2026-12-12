-- Extra settings used in experiment E2 (add before the CREATE TABLE statements).
SET 'execution.checkpointing.interval' = '10 s';   -- e2b and e2c only (not e2a)
SET 'table.exec.source.idle-timeout'   = '10 s';
-- Sink options for e2c (exactly-once), inside the WITH (...) of surge_prices:
--   'sink.delivery-guarantee'           = 'exactly-once',
--   'sink.transactional-id-prefix'      = 'surge-e2c',
--   'properties.transaction.timeout.ms' = '600000'
-- Readers use isolation.level = read_committed.
