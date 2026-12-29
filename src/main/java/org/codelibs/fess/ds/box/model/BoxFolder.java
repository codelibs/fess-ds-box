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

import java.util.EnumSet;

import org.codelibs.fess.ds.box.BoxClient;

import com.fasterxml.jackson.databind.JsonNode;

/**
 * A folder on Box.
 */
public class BoxFolder extends BoxItem {

    /** The permissions the current user can have on a folder. */
    public enum Permission {
        /** {@code CAN_DOWNLOAD}. */
        CAN_DOWNLOAD,
        /** {@code CAN_UPLOAD}. */
        CAN_UPLOAD,
        /** {@code CAN_RENAME}. */
        CAN_RENAME,
        /** {@code CAN_DELETE}. */
        CAN_DELETE,
        /** {@code CAN_SHARE}. */
        CAN_SHARE,
        /** {@code CAN_INVITE_COLLABORATOR}. */
        CAN_INVITE_COLLABORATOR,
        /** {@code CAN_SET_SHARE_ACCESS}. */
        CAN_SET_SHARE_ACCESS;
    }

    /**
     * Constructs a folder.
     *
     * @param client the client to request the folder with
     * @param id the folder ID
     */
    public BoxFolder(final BoxClient client, final String id) {
        super(client, id);
    }

    /**
     * Requests the folder's metadata.
     *
     * @param fields the fields to request
     * @return the metadata
     */
    public Info getInfo(final String... fields) {
        return new Info(client.getFolderJson(getID(), fields));
    }

    /**
     * Lists the items directly in the folder, one page at a time as they are iterated.
     *
     * @param fields the fields to request, or none for Box's default set
     * @return the items
     */
    public Iterable<BoxItem.Info> getChildren(final String... fields) {
        return client.getFolderItems(getID(), fields);
    }

    /** Metadata of a folder. */
    public class Info extends BoxItem.Info {

        /**
         * Constructs folder metadata.
         *
         * @param json the folder JSON
         */
        public Info(final String json) {
            super(json);
        }

        /**
         * Constructs folder metadata.
         *
         * @param json the folder JSON
         */
        public Info(final JsonNode json) {
            super(json);
        }

        /**
         * Returns the item this metadata belongs to.
         *
         * @return the item this metadata belongs to
         */
        public BoxFolder getResource() {
            return BoxFolder.this;
        }

        /**
         * Returns the permissions.
         *
         * @return the permissions
         */
        public EnumSet<Permission> getPermissions() {
            return JsonValues.permissions(Permission.class, json, "permissions");
        }

        /**
         * Returns whether the item is watermarked.
         *
         * @return whether the item is watermarked
         */
        public boolean getIsWatermarked() {
            return json.path("watermark_info").path("is_watermarked").asBoolean();
        }

        /**
         * Returns whether the item has collaborations.
         *
         * @return whether the item has collaborations
         */
        public boolean getHasCollaborations() {
            return json.path("has_collaborations").asBoolean();
        }
    }
}
