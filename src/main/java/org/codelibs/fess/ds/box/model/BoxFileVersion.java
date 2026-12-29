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
 * A version of a file.
 */
public class BoxFileVersion extends BoxInfo {

    private final String fileID;

    /**
     * Constructs a file version.
     *
     * @param json the file version JSON
     * @param fileID the ID of the file
     */
    public BoxFileVersion(final JsonNode json, final String fileID) {
        super(json);
        this.fileID = fileID;
    }

    /**
     * Returns the ID of the file.
     *
     * @return the ID of the file
     */
    public String getFileID() {
        return fileID;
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
     * Returns the ID of the version.
     *
     * @return the ID of the version
     */
    public String getVersionID() {
        return getID();
    }

    /**
     * Returns the SHA-1 of the content.
     *
     * @return the SHA-1 of the content
     */
    public String getSha1() {
        return JsonValues.text(json, "sha1");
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
     * Returns the size.
     *
     * @return the size
     */
    public long getSize() {
        return json.path("size").asLong();
    }

    /**
     * Returns the uploader display name.
     *
     * @return the uploader display name
     */
    public String getUploaderDisplayName() {
        return JsonValues.text(json, "uploader_display_name");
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
     * Returns the modified at.
     *
     * @return the modified at
     */
    public Date getModifiedAt() {
        return JsonValues.date(json, "modified_at");
    }

    /**
     * Returns the trashed at.
     *
     * @return the trashed at
     */
    public Date getTrashedAt() {
        return JsonValues.date(json, "trashed_at");
    }

    /**
     * Returns the restored at.
     *
     * @return the restored at
     */
    public Date getRestoredAt() {
        return JsonValues.date(json, "restored_at");
    }

    /**
     * Returns the purged at.
     *
     * @return the purged at
     */
    public Date getPurgedAt() {
        return JsonValues.date(json, "purged_at");
    }

    /**
     * Returns the modified by.
     *
     * @return the modified by
     */
    public BoxUser.Info getModifiedBy() {
        return user("modified_by");
    }

    /**
     * Returns the trashed by.
     *
     * @return the trashed by
     */
    public BoxUser.Info getTrashedBy() {
        return user("trashed_by");
    }

    /**
     * Returns the restored by.
     *
     * @return the restored by
     */
    public BoxUser.Info getRestoredBy() {
        return user("restored_by");
    }

    /**
     * Returns the version number.
     *
     * @return the version number
     */
    public Long getVersionNumber() {
        final String value = JsonValues.text(json, "version_number");
        return value == null ? null : Long.valueOf(value);
    }

    private BoxUser.Info user(final String name) {
        final JsonNode node = JsonValues.node(json, name);
        return node == null ? null : new BoxUser.Info(node);
    }
}
