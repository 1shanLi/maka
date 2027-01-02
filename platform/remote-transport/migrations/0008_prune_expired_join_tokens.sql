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

CREATE INDEX IF NOT EXISTS join_tokens_expires ON join_tokens(expires_at_ms);

CREATE INDEX IF NOT EXISTS join_tokens_exhausted
ON join_tokens(token_hash)
WHERE used_count >= max_uses;

DELETE FROM join_tokens
WHERE expires_at_ms <= CAST((julianday('now') - 2440587.5) * 86400000 AS INTEGER);

DELETE FROM join_tokens
WHERE used_count >= max_uses;
