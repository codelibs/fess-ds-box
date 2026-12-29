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
 * The shared link of an item.
 */
public class BoxSharedLink extends BoxInfo {

    /** Who a shared link is open to. */
    public enum Access {
        /** {@code DEFAULT}. */
        DEFAULT,
        /** {@code OPEN}. */
        OPEN,
        /** {@code COMPANY}. */
        COMPANY,
        /** {@code COLLABORATORS}. */
        COLLABORATORS;
    }

    /**
     * Constructs a shared link.
     *
     * @param json the shared link JSON
     */
    public BoxSharedLink(final JsonNode json) {
        super(json);
    }

    /**
     * Returns the URL of the link.
     *
     * @return the URL of the link
     */
    public String getURL() {
        return JsonValues.text(json, "url");
    }

    /**
     * Returns the download URL of the link.
     *
     * @return the download URL of the link
     */
    public String getDownloadURL() {
        return JsonValues.text(json, "download_url");
    }

    /**
     * Returns the custom URL.
     *
     * @return the custom URL
     */
    public String getVanityURL() {
        return JsonValues.text(json, "vanity_url");
    }

    /**
     * Returns the vanity name.
     *
     * @return the vanity name
     */
    public String getVanityName() {
        return JsonValues.text(json, "vanity_name");
    }

    /**
     * Returns whether a password is required.
     *
     * @return whether a password is required
     */
    public boolean getIsPasswordEnabled() {
        return json.path("is_password_enabled").asBoolean();
    }

    /**
     * Returns the unshared date.
     *
     * @return the unshared date
     */
    public Date getUnsharedDate() {
        return JsonValues.date(json, "unshared_at");
    }

    /**
     * Returns the download count.
     *
     * @return the download count
     */
    public long getDownloadCount() {
        return json.path("download_count").asLong();
    }

    /**
     * Returns the preview count.
     *
     * @return the preview count
     */
    public long getPreviewCount() {
        return json.path("preview_count").asLong();
    }

    /**
     * Returns the access.
     *
     * @return the access
     */
    public Access getAccess() {
        return JsonValues.constant(Access.class, JsonValues.text(json, "access"));
    }

    /**
     * Returns the effective access.
     *
     * @return the effective access
     */
    public Access getEffectiveAccess() {
        return JsonValues.constant(Access.class, JsonValues.text(json, "effective_access"));
    }

    /**
     * Returns the permissions.
     *
     * @return the permissions
     */
    public Permissions getPermissions() {
        final JsonNode node = JsonValues.node(json, "permissions");
        return node == null ? null : new Permissions(node);
    }

    /** What a shared link allows. */
    public static class Permissions extends BoxInfo {

        /**
         * Constructs the permissions of a shared link.
         *
         * @param json the permissions JSON
         */
        public Permissions(final JsonNode json) {
            super(json);
        }

        /**
         * Returns whether downloading is allowed.
         *
         * @return whether downloading is allowed
         */
        public boolean getCanDownload() {
            return json.path("can_download").asBoolean();
        }

        /**
         * Returns whether previewing is allowed.
         *
         * @return whether previewing is allowed
         */
        public boolean getCanPreview() {
            return json.path("can_preview").asBoolean();
        }

        /**
         * Returns whether editing is allowed.
         *
         * @return whether editing is allowed
         */
        public boolean getCanEdit() {
            return json.path("can_edit").asBoolean();
        }
    }
}
