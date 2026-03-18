-- Add CHECK constraints to existing tables that were created before these
-- constraints were added to the CREATE TABLE definition. No-op on fresh installs
-- where the inline constraints already exist.
--
-- Run this migration separately (not concurrently with DML) as ALTER TABLE
-- ADD CONSTRAINT acquires AccessExclusiveLock.

DO $$ BEGIN
    ALTER TABLE tasks ADD CONSTRAINT chk_max_retries CHECK (max_retries >= 0);
EXCEPTION WHEN duplicate_object THEN NULL;
END $$;

DO $$ BEGIN
    ALTER TABLE tasks ADD CONSTRAINT chk_visibility_timeout CHECK (visibility_timeout_secs >= 1);
EXCEPTION WHEN duplicate_object THEN NULL;
END $$;

DO $$ BEGIN
    ALTER TABLE tasks ADD CONSTRAINT chk_retry_backoff CHECK (retry_backoff_base_secs >= 0);
EXCEPTION WHEN duplicate_object THEN NULL;
END $$;

DO $$ BEGIN
    ALTER TABLE tasks ADD CONSTRAINT chk_retry_count CHECK (retry_count >= 0);
EXCEPTION WHEN duplicate_object THEN NULL;
END $$;
