/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.cloudberry.dlagent.iceberg;

import com.fasterxml.jackson.core.StreamReadFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.ObjectReader;

/** Shared Jackson mapper for Iceberg single-value partition JSON. */
final class StructJson {
    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final ObjectReader STRICT_READER = MAPPER.reader()
            .with(StreamReadFeature.STRICT_DUPLICATE_DETECTION);

    private StructJson() {
    }

    /** JSON text the agent wrote itself, as a tree. */
    static JsonNode readTree(String json) {
        try {
            return MAPPER.readTree(json);
        } catch (Exception impossible) {
            throw new IllegalStateException("Iceberg wrote JSON that does not parse", impossible);
        }
    }

    /** Parses caller-supplied JSON, rejecting duplicate object keys. */
    static JsonNode readStrictTree(String json) throws Exception {
        return STRICT_READER.readTree(json);
    }

    static ObjectMapper mapper() {
        return MAPPER;
    }
}
