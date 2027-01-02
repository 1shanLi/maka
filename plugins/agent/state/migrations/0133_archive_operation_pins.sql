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

-- Persistent index of RecoveryRef (deployment, namespace, operation) triples pinned
-- inside cold-archived sessions so lifecycle GC preserves pinned operation receipts
-- without decompressing archive payloads.
CREATE TABLE agent_archive_operation_pins (
    namespace_id INTEGER NOT NULL REFERENCES agent_session_archives(namespace_id) ON DELETE CASCADE,
    deployment TEXT NOT NULL,
    namespace TEXT NOT NULL,
    operation TEXT NOT NULL,
    PRIMARY KEY (namespace_id, deployment, namespace, operation)
);

CREATE INDEX agent_archive_operation_pins_key
ON agent_archive_operation_pins(deployment, namespace, operation);

-- Expression index on hot agent_operation_pins so lifecycle GC probes pin status
-- per candidate operation in O(log N) instead of scanning all hot pins per batch.
CREATE INDEX agent_operation_pins_key
ON agent_operation_pins(
    json_extract(reference_json, '$.source.deployment'),
    json_extract(reference_json, '$.namespace'),
    json_extract(reference_json, '$.operation')
);
