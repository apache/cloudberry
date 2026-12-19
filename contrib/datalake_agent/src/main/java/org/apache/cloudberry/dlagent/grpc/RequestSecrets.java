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
package org.apache.cloudberry.dlagent.grpc;

import com.google.protobuf.Descriptors.FieldDescriptor;
import com.google.protobuf.ListValue;
import com.google.protobuf.Message;
import com.google.protobuf.Struct;
import com.google.protobuf.Value;
import org.apache.cloudberry.dlagent.mapper.RequestOptionMapper;
import org.apache.cloudberry.dlagent.proto.Header;
import org.apache.cloudberry.dlagent.proto.StorageConfig;
import org.apache.cloudberry.dlagent.security.CredentialScrubber;

import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Finds and redacts credential values anywhere in a request message.
 *
 * Options reach the agent as name/value pairs in three shapes: a Header, a
 * Struct field, and a map<string, string> entry.  {@link #collect} gathers
 * their raw values for thread-local scrubbing of arbitrary log lines, while
 * {@link #redact} replaces credential values structurally before a request
 * message is formatted for DEBUG logging -- so values containing quotes,
 * backslashes or control characters that TextFormat escapes never leak.
 */
final class RequestSecrets {
    private static final Value REDACTED_VALUE = Value.newBuilder()
            .setStringValue(CredentialScrubber.REDACTED).build();

    private RequestSecrets() {
    }

    static Message redact(Message message) {
        if (message instanceof StorageConfig storage) {
            /*
             * Every value of credentials is one, whatever its name.  So is a
             * value of options under a credential's name, one put in the
             * wrong map.
             */
            StorageConfig.Builder copy = null;
            for (String key : storage.getCredentialsMap().keySet()) {
                if (copy == null) {
                    copy = storage.toBuilder();
                }
                copy.putCredentials(key, CredentialScrubber.REDACTED);
            }
            for (String key : storage.getOptionsMap().keySet()) {
                if (RequestOptionMapper.isCredentialOption(key)) {
                    if (copy == null) {
                        copy = storage.toBuilder();
                    }
                    copy.putOptions(key, CredentialScrubber.REDACTED);
                }
            }
            return copy == null ? storage : copy.build();
        }
        if (message instanceof Header header) {
            if (!RequestOptionMapper.isCredentialOption(header.getKey()) || header.getValuesCount() == 0) {
                return header;
            }
            Header.Builder copy = header.toBuilder().clearValues();
            for (int i = 0; i < header.getValuesCount(); i++) {
                copy.addValues(CredentialScrubber.REDACTED);
            }
            return copy.build();
        }
        if (message instanceof Struct struct) {
            return redactStruct(struct);
        }
        Message.Builder builder = null;
        for (Map.Entry<FieldDescriptor, Object> field : message.getAllFields().entrySet()) {
            FieldDescriptor descriptor = field.getKey();
            if (descriptor.getJavaType() != FieldDescriptor.JavaType.MESSAGE) {
                continue;
            }
            if (descriptor.isMapField()) {
                List<?> entries = (List<?>) field.getValue();
                for (int i = 0; i < entries.size(); i++) {
                    Message entry = (Message) entries.get(i);
                    Message redacted = redactMapEntry(entry);
                    if (redacted != entry) {
                        if (builder == null) {
                            builder = message.toBuilder();
                        }
                        builder.setRepeatedField(descriptor, i, redacted);
                    }
                }
            } else if (descriptor.isRepeated()) {
                List<?> elements = (List<?>) field.getValue();
                for (int i = 0; i < elements.size(); i++) {
                    Message element = (Message) elements.get(i);
                    Message redacted = redact(element);
                    if (redacted != element) {
                        if (builder == null) {
                            builder = message.toBuilder();
                        }
                        builder.setRepeatedField(descriptor, i, redacted);
                    }
                }
            } else {
                Message nested = (Message) field.getValue();
                Message redacted = redact(nested);
                if (redacted != nested) {
                    if (builder == null) {
                        builder = message.toBuilder();
                    }
                    builder.setField(descriptor, redacted);
                }
            }
        }
        return builder == null ? message : builder.build();
    }

    private static Struct redactStruct(Struct struct) {
        Struct.Builder copy = null;
        for (Map.Entry<String, Value> entry : struct.getFieldsMap().entrySet()) {
            String key = entry.getKey();
            Value value = entry.getValue();
            Value redacted = RequestOptionMapper.isCredentialOption(key)
                    ? redactValueScalars(value)
                    : redactValueNested(value);
            if (redacted != value) {
                if (copy == null) {
                    copy = struct.toBuilder();
                }
                copy.putFields(key, redacted);
            }
        }
        return copy == null ? struct : copy.build();
    }

    private static Value redactValueNested(Value value) {
        if (value.hasStructValue()) {
            Struct redacted = redactStruct(value.getStructValue());
            return redacted == value.getStructValue() ? value
                    : Value.newBuilder().setStructValue(redacted).build();
        }
        if (value.hasListValue()) {
            List<Value> items = value.getListValue().getValuesList();
            ListValue.Builder list = null;
            for (int i = 0; i < items.size(); i++) {
                Value item = items.get(i);
                Value redacted = redactValueNested(item);
                if (redacted != item) {
                    if (list == null) {
                        list = value.getListValue().toBuilder();
                    }
                    list.setValues(i, redacted);
                }
            }
            return list == null ? value : Value.newBuilder().setListValue(list).build();
        }
        return value;
    }

    /* Every scalar under a credential's name is hidden, a number or a boolean as well as a string. */
    private static Value redactValueScalars(Value value) {
        return switch (value.getKindCase()) {
            case STRING_VALUE, NUMBER_VALUE, BOOL_VALUE -> REDACTED_VALUE;
            case LIST_VALUE -> {
                ListValue.Builder list = ListValue.newBuilder();
                value.getListValue().getValuesList().forEach(v -> list.addValues(redactValueScalars(v)));
                yield Value.newBuilder().setListValue(list).build();
            }
            case STRUCT_VALUE -> {
                Struct.Builder s = Struct.newBuilder();
                value.getStructValue().getFieldsMap()
                        .forEach((k, v) -> s.putFields(k, redactValueScalars(v)));
                yield Value.newBuilder().setStructValue(s).build();
            }
            default -> value;
        };
    }

    private static Message redactMapEntry(Message entry) {
        FieldDescriptor keyField = entry.getDescriptorForType().findFieldByName("key");
        FieldDescriptor valueField = entry.getDescriptorForType().findFieldByName("value");
        Object key = entry.getField(keyField);
        Object value = entry.getField(valueField);
        if (value instanceof Message nested) {
            Message redacted = redact(nested);
            return redacted == nested ? entry : entry.toBuilder().setField(valueField, redacted).build();
        }
        if (key instanceof String name && RequestOptionMapper.isCredentialOption(name)
                && valueField.getJavaType() == FieldDescriptor.JavaType.STRING) {
            return entry.toBuilder().setField(valueField, CredentialScrubber.REDACTED).build();
        }
        return entry;
    }

    static void collect(Message message, Set<String> into) {
        if (message instanceof StorageConfig storage) {
            // Every value of the credentials map is one, whatever its name.
            storage.getCredentialsMap().values().forEach(value -> add(value, into));
        }
        if (message instanceof Header header) {
            if (RequestOptionMapper.isCredentialOption(header.getKey())) {
                header.getValuesList().forEach(value -> add(value, into));
            }
            return;
        }
        if (message instanceof Struct struct) {
            collect(struct, into);
            return;
        }
        for (Map.Entry<FieldDescriptor, Object> field : message.getAllFields().entrySet()) {
            FieldDescriptor descriptor = field.getKey();
            if (descriptor.getJavaType() != FieldDescriptor.JavaType.MESSAGE) {
                continue;
            }
            if (descriptor.isMapField()) {
                for (Object entry : (List<?>) field.getValue()) {
                    collectMapEntry((Message) entry, into);
                }
            } else if (descriptor.isRepeated()) {
                for (Object element : (List<?>) field.getValue()) {
                    collect((Message) element, into);
                }
            } else {
                collect((Message) field.getValue(), into);
            }
        }
    }

    private static void collect(Struct struct, Set<String> into) {
        struct.getFieldsMap().forEach((key, value) -> {
            if (RequestOptionMapper.isCredentialOption(key)) {
                addScalars(value, into);
            } else {
                collectNested(value, into);
            }
        });
    }

    /* As redactValueNested: structs at any depth of lists. */
    private static void collectNested(Value value, Set<String> into) {
        if (value.hasStructValue()) {
            collect(value.getStructValue(), into);
        } else if (value.hasListValue()) {
            value.getListValue().getValuesList().forEach(element -> collectNested(element, into));
        }
    }

    private static void collectMapEntry(Message entry, Set<String> into) {
        FieldDescriptor keyField = entry.getDescriptorForType().findFieldByName("key");
        FieldDescriptor valueField = entry.getDescriptorForType().findFieldByName("value");
        Object key = entry.getField(keyField);
        Object value = entry.getField(valueField);
        if (value instanceof Message nested) {
            collect(nested, into);
        } else if (key instanceof String name && RequestOptionMapper.isCredentialOption(name)) {
            add(String.valueOf(value), into);
        }
    }

    private static void addScalars(Value value, Set<String> into) {
        // Collect only string values, including those nested in lists and structs
        switch (value.getKindCase()) {
            case STRING_VALUE -> add(value.getStringValue(), into);
            case LIST_VALUE -> value.getListValue().getValuesList().forEach(v -> addScalars(v, into));
            case STRUCT_VALUE -> value.getStructValue().getFieldsMap().values()
                    .forEach(v -> addScalars(v, into));
        }
    }

    /*
     * Trimmed as well: the option mapper hands the libraries the trimmed
     * value, so that is the form their messages would quote.
     */
    private static void add(String value, Set<String> into) {
        if (value != null && !value.isBlank()) {
            into.add(value);
            into.add(value.trim());
        }
    }
}
