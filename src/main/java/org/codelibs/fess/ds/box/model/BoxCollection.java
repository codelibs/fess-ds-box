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

import com.fasterxml.jackson.databind.JsonNode;

/**
 * A collection an item belongs to.
 */
public final class BoxCollection {

    private BoxCollection() {
    }

    /** A collection, as it appears in a Box response. */
    public static class Info extends BoxInfo {

        /**
         * Constructs a collection.
         *
         * @param json the collection JSON
         */
        public Info(final JsonNode json) {
            super(json);
        }

        /**
         * Returns the ID.
         *
         * @return the ID
         */
        public String getID() {
            return JsonValues.text(json, "id");
        }

        /**
         * Returns the name.
         *
         * @return the name
         */
        public String getName() {
            return JsonValues.text(json, "name");
        }

        /**
         * Returns the collection type.
         *
         * @return the collection type
         */
        public String getCollectionType() {
            return JsonValues.text(json, "collection_type");
        }
    }
}
