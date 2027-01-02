-- Licensed to the Apache Software Foundation (ASF) under one
-- or more contributor license agreements.  See the NOTICE file
-- distributed with this work for additional information
-- regarding copyright ownership.  The ASF licenses this file
-- to you under the Apache License, Version 2.0 (the
-- "License"); you may not use this file except in compliance
-- with the License.  You may obtain a copy of the License at
--
--     http://www.apache.org/licenses/LICENSE-2.0
--
-- Unless required by applicable law or agreed to in writing,
-- software distributed under the License is distributed on an
-- "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
-- KIND, either express or implied.  See the License for the
-- specific language governing permissions and limitations
-- under the License.

ALTER TABLE application_operations ADD COLUMN settled_at INTEGER;
ALTER TABLE application_operations ADD COLUMN request_pack_id INTEGER;
ALTER TABLE application_intents ADD COLUMN target_deployment TEXT;
ALTER TABLE application_intents ADD COLUMN namespace TEXT;
ALTER TABLE application_intents ADD COLUMN settled_at INTEGER;
ALTER TABLE application_intents ADD COLUMN reference_pack_id INTEGER;
ALTER TABLE application_intents ADD COLUMN recovery_pack_id INTEGER;

-- Durable, crash-recoverable queue of owned_by_apps=1 content_packs whose
-- referencing application_operations/application_intents rows were pruned.
CREATE TABLE application_pack_gc_candidates (
    pack_id INTEGER PRIMARY KEY REFERENCES content_packs(id) ON DELETE CASCADE
);

DROP TRIGGER IF EXISTS operation_content_released;
CREATE TRIGGER operation_content_released AFTER DELETE ON application_operations
WHEN OLD.outcome_content_id IS NOT NULL BEGIN
    INSERT OR IGNORE INTO pending_content_releases(content_id) VALUES (OLD.outcome_content_id);
END;

CREATE TRIGGER application_operation_settled_insert
AFTER INSERT ON application_operations
WHEN json_extract(NEW.outcome_json, '$.kind') IN ('returned', 'not_executed')
 AND json_extract(NEW.cleanup_json, '$.kind') = 'confirmed'
BEGIN
    UPDATE application_operations
    SET settled_at = CAST((julianday('now') - 2440587.5) * 86400000 AS INTEGER)
    WHERE rowid = NEW.rowid AND settled_at IS NULL;
    UPDATE application_intents
    SET settled_at = COALESCE(
        NEW.settled_at,
        CAST((julianday('now') - 2440587.5) * 86400000 AS INTEGER)
    )
    WHERE target_deployment = NEW.deployment
      AND namespace = NEW.namespace
      AND operation = NEW.operation
      AND settled_at IS NULL;
END;

CREATE TRIGGER application_operation_settled_update
AFTER UPDATE OF outcome_json, cleanup_json ON application_operations
WHEN json_extract(NEW.outcome_json, '$.kind') IN ('returned', 'not_executed')
 AND json_extract(NEW.cleanup_json, '$.kind') = 'confirmed'
BEGIN
    UPDATE application_operations
    SET settled_at = CAST((julianday('now') - 2440587.5) * 86400000 AS INTEGER)
    WHERE rowid = NEW.rowid AND settled_at IS NULL;
    UPDATE application_intents
    SET settled_at = COALESCE(
        NEW.settled_at,
        CAST((julianday('now') - 2440587.5) * 86400000 AS INTEGER)
    )
    WHERE target_deployment = NEW.deployment
      AND namespace = NEW.namespace
      AND operation = NEW.operation
      AND settled_at IS NULL;
END;
