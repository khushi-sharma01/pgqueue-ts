-- Stop API/workers before migrating. Existing active claims are recovered by the reaper.
ALTER TABLE jobs ADD COLUMN IF NOT EXISTS lease_token uuid;
