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
 * A value read from a Box API response.
 *
 * <p>The classes of this package keep the getter names and value types of the classes of the same
 * names in Box Java SDK 5 ({@code com.box.sdk}), which the data store used to hand to crawl
 * scripts, so that expressions such as {@code file.owned_by.login} or
 * {@code file.shared_link.URL} keep working on Box Java SDK 10.</p>
 */
public abstract class BoxInfo {

    /** The response JSON this value was read from. */
    protected final JsonNode json;

    /**
     * Constructs a value.
     *
     * @param json the response JSON
     */
    protected BoxInfo(final JsonNode json) {
        this.json = json;
    }

    /**
     * Returns the response JSON this value was read from.
     *
     * @return the JSON text
     */
    public String getJson() {
        return json.toString();
    }
}
