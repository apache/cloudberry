-- Licensed to the Apache Software Foundation (ASF) under one or more
-- contributor license agreements.  See the NOTICE file distributed with
-- this work for additional information regarding copyright ownership.
-- The ASF licenses this file to You under the Apache License, Version 2.0
-- (the "License"); you may not use this file except in compliance with
-- the License.  You may obtain a copy of the License at
--
--     http://www.apache.org/licenses/LICENSE-2.0
--
-- Unless required by applicable law or agreed to in writing, software
-- distributed under the License is distributed on an "AS IS" BASIS,
-- WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
-- See the License for the specific language governing permissions and
-- limitations under the License.

\echo Use "CREATE EXTENSION catalogless" to load this file. \quit

GRANT USAGE ON SCHEMA catalogless TO PUBLIC;

-- The parser builds the marker call. The custom path supplies the distribution.
CREATE FUNCTION catalogless_scan(integer, text) RETURNS SETOF record
AS 'MODULE_PATHNAME', 'catalogless_scan'
LANGUAGE C VOLATILE PARALLEL UNSAFE EXECUTE ON ANY;

-- Only commands dispatched to writer segments may change the registry.
CREATE FUNCTION catalogless_drop_internal(text, integer) RETURNS void
AS 'MODULE_PATHNAME', 'catalogless_drop_internal'
LANGUAGE C VOLATILE PARALLEL UNSAFE;

CREATE FUNCTION catalogless_discard_internal() RETURNS void
AS 'MODULE_PATHNAME', 'catalogless_discard_internal'
LANGUAGE C VOLATILE PARALLEL UNSAFE;
