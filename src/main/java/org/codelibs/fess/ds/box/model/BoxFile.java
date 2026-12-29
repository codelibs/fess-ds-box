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

import java.io.IOException;
import java.io.OutputStream;
import java.net.URL;
import java.util.EnumSet;
import java.util.List;

import org.codelibs.fess.ds.box.BoxClient;

import com.fasterxml.jackson.databind.JsonNode;

/**
 * A file on Box.
 */
public class BoxFile extends BoxItem {

    /** The permissions the current user can have on a file. */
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
        /** {@code CAN_SET_SHARE_ACCESS}. */
        CAN_SET_SHARE_ACCESS,
        /** {@code CAN_PREVIEW}. */
        CAN_PREVIEW,
        /** {@code CAN_COMMENT}. */
        CAN_COMMENT,
        /** {@code CAN_ANNOTATE}. */
        CAN_ANNOTATE,
        /** {@code CAN_INVITE_COLLABORATOR}. */
        CAN_INVITE_COLLABORATOR,
        /** {@code CAN_VIEW_ANNOTATIONS_ALL}. */
        CAN_VIEW_ANNOTATIONS_ALL,
        /** {@code CAN_VIEW_ANNOTATIONS_SELF}. */
        CAN_VIEW_ANNOTATIONS_SELF;
    }

    /**
     * Constructs a file.
     *
     * @param client the client to request the file with
     * @param id the file ID
     */
    public BoxFile(final BoxClient client, final String id) {
        super(client, id);
    }

    /**
     * Requests the file's metadata.
     *
     * @param fields the fields to request
     * @return the metadata
     */
    public Info getInfo(final String... fields) {
        return new Info(client.getFileJson(getID(), fields));
    }

    /**
     * Requests a URL the file's content can be downloaded from.
     *
     * @return the download URL
     */
    public URL getDownloadURL() {
        return client.getDownloadURL(getID());
    }

    /**
     * Downloads the file's content.
     *
     * @param output where to write the content
     * @throws IOException if the content cannot be transferred
     */
    public void download(final OutputStream output) throws IOException {
        client.download(getID(), output);
    }

    /**
     * Requests the collaborations of the file.
     *
     * @return the collaborations
     */
    public List<BoxCollaboration.Info> getAllFileCollaborations() {
        return client.getFileCollaborations(getID());
    }

    /** Metadata of a file. */
    public class Info extends BoxItem.Info {

        /**
         * Constructs file metadata.
         *
         * @param json the file JSON
         */
        public Info(final String json) {
            super(json);
        }

        /**
         * Constructs file metadata.
         *
         * @param json the file JSON
         */
        public Info(final JsonNode json) {
            super(json);
        }

        /**
         * Returns the item this metadata belongs to.
         *
         * @return the item this metadata belongs to
         */
        public BoxFile getResource() {
            return BoxFile.this;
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
         * Returns the version number.
         *
         * @return the version number
         */
        public String getVersionNumber() {
            return JsonValues.text(json, "version_number");
        }

        /**
         * Returns the comment count.
         *
         * @return the comment count
         */
        public long getCommentCount() {
            return json.path("comment_count").asLong();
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
         * Returns the extension.
         *
         * @return the extension
         */
        public String getExtension() {
            return JsonValues.text(json, "extension");
        }

        /**
         * Returns whether the file is a package.
         *
         * @return whether the file is a package
         */
        public boolean getIsPackage() {
            return json.path("is_package").asBoolean();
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
        public Boolean getHasCollaborations() {
            return JsonValues.bool(json, "has_collaborations");
        }

        /**
         * Returns the version.
         *
         * @return the version
         */
        public BoxFileVersion getVersion() {
            final JsonNode node = JsonValues.node(json, "file_version");
            return node == null ? null : new BoxFileVersion(node, BoxFile.this.getID());
        }

        /**
         * Returns the lock.
         *
         * @return the lock
         */
        public BoxLock getLock() {
            final JsonNode node = JsonValues.node(json, "lock");
            return node == null ? null : new BoxLock(node);
        }
    }
}
