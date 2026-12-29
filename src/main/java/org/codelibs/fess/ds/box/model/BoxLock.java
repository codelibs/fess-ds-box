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

import java.util.Date;

import com.fasterxml.jackson.databind.JsonNode;

/**
 * The lock on a file.
 */
public class BoxLock extends BoxInfo {

    /**
     * Constructs a lock.
     *
     * @param json the lock JSON
     */
    public BoxLock(final JsonNode json) {
        super(json);
    }

    /**
     * Returns the ID.
     *
     * @return the ID
     */
    public String getId() {
        return JsonValues.text(json, "id");
    }

    /**
     * Returns the type.
     *
     * @return the type
     */
    public String getType() {
        return JsonValues.text(json, "type");
    }

    /**
     * Returns the created at.
     *
     * @return the created at
     */
    public Date getCreatedAt() {
        return JsonValues.date(json, "created_at");
    }

    /**
     * Returns the expires at.
     *
     * @return the expires at
     */
    public Date getExpiresAt() {
        return JsonValues.date(json, "expires_at");
    }

    /**
     * Returns whether the lock prevents downloading.
     *
     * @return whether the lock prevents downloading
     */
    public Boolean getIsDownloadPrevented() {
        return JsonValues.bool(json, "is_download_prevented");
    }

    /**
     * Returns the created by.
     *
     * @return the created by
     */
    public BoxUser.Info getCreatedBy() {
        final JsonNode node = JsonValues.node(json, "created_by");
        return node == null ? null : new BoxUser.Info(node);
    }
}
