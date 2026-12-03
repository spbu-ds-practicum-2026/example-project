-- Authoritative topology directory. Only the metadata shard (shard-a) is
-- consulted for generation publication; every shard carries the same schema.
CREATE TABLE IF NOT EXISTS shard_topology (
  singleton BOOLEAN PRIMARY KEY DEFAULT TRUE CHECK (singleton),
  generation BIGINT NOT NULL CHECK (generation > 0),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS shard_catalog (
  shard_id TEXT PRIMARY KEY,
  state VARCHAR(12) NOT NULL CHECK (state IN ('ACTIVE','ADDING','DRAINING')),
  generation BIGINT NOT NULL CHECK (generation > 0),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS shard_account_routes (
  account_id UUID PRIMARY KEY,
  source_shard TEXT NOT NULL,
  destination_shard TEXT NOT NULL,
  phase VARCHAR(16) NOT NULL CHECK (phase IN ('STARTED','COPIED','ROUTED','CLEANED')),
  generation BIGINT NOT NULL,
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
