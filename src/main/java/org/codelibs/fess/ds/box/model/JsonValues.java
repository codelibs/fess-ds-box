/*
 * Copyright 2012-2025 CodeLibs Project and the Others.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND,
 * either express or implied. See the License for the specific language
 * governing permissions and limitations under the License.
 */
package org.codelibs.fess.ds.box.model;

import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.Date;
import java.util.EnumSet;
import java.util.List;
import java.util.Locale;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

/**
 * Reads values from a Box API response. An absent member and a JSON null are both read as "not set".
 */
final class JsonValues {

    private static final ObjectMapper objectMapper = new ObjectMapper();

    private JsonValues() {
    }

    static JsonNode parse(final String json) {
        try {
            return objectMapper.readTree(json);
        } catch (final JsonProcessingException e) {
            throw new IllegalArgumentException("Invalid JSON: " + json, e);
        }
    }

    static JsonNode node(final JsonNode json, final String name) {
        final JsonNode node = json.get(name);
        return node == null || node.isNull() ? null : node;
    }

    static String text(final JsonNode json, final String name) {
        final JsonNode node = node(json, name);
        return node == null ? null : node.asText();
    }

    static Boolean bool(final JsonNode json, final String name) {
        final JsonNode node = node(json, name);
        return node == null ? null : node.asBoolean();
    }

    static Date date(final JsonNode json, final String name) {
        final String value = text(json, name);
        return value == null ? null : Date.from(OffsetDateTime.parse(value).toInstant());
    }

    static List<String> texts(final JsonNode json, final String name) {
        final JsonNode node = node(json, name);
        if (node == null) {
            return null;
        }
        final List<String> values = new ArrayList<>(node.size());
        node.forEach(value -> values.add(value.asText()));
        return values;
    }

    /** Returns the constant Box's value stands for, or null if there is none. */
    static <E extends Enum<E>> E constant(final Class<E> type, final String value) {
        if (value == null) {
            return null;
        }
        final String name = value.replace(' ', '_').replace('-', '_').toUpperCase(Locale.ROOT);
        for (final E constant : type.getEnumConstants()) {
            if (constant.name().equals(name)) {
                return constant;
            }
        }
        return null;
    }

    /** Returns the permissions that are true. */
    static <E extends Enum<E>> EnumSet<E> permissions(final Class<E> type, final JsonNode json, final String name) {
        final JsonNode node = node(json, name);
        if (node == null) {
            return null;
        }
        final EnumSet<E> permissions = EnumSet.noneOf(type);
        node.fields().forEachRemaining(entry -> {
            final E permission = constant(type, entry.getKey());
            if (permission != null && entry.getValue().asBoolean()) {
                permissions.add(permission);
            }
        });
        return permissions;
    }
}
