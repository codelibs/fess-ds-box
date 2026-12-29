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

import java.util.ArrayList;
import java.util.Date;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

import org.codelibs.fess.ds.box.BoxClient;

import com.fasterxml.jackson.databind.JsonNode;

/**
 * A file, folder or web link on Box.
 */
public class BoxItem {

    /** The client requests for this item are made with. */
    protected final BoxClient client;

    private final String id;

    /**
     * Constructs an item.
     *
     * @param client the client to request the item with
     * @param id the item ID
     */
    public BoxItem(final BoxClient client, final String id) {
        this.client = client;
        this.id = id;
    }

    /**
     * Returns the item ID.
     *
     * @return the item ID
     */
    public String getID() {
        return id;
    }

    /**
     * Metadata of an item. Fields that were not requested, or that Box did not return, are null
     * (0 or false for numbers and flags).
     */
    public class Info extends BoxInfo {

        /**
         * Constructs item metadata.
         *
         * @param json the item JSON
         */
        public Info(final String json) {
            this(JsonValues.parse(json));
        }

        /**
         * Constructs item metadata.
         *
         * @param json the item JSON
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
            return id;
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
         * Returns the sequence ID.
         *
         * @return the sequence ID
         */
        public String getSequenceID() {
            return JsonValues.text(json, "sequence_id");
        }

        /**
         * Returns the entity tag.
         *
         * @return the entity tag
         */
        public String getEtag() {
            return JsonValues.text(json, "etag");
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
         * Returns the description.
         *
         * @return the description
         */
        public String getDescription() {
            return JsonValues.text(json, "description");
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
         * Returns the purged at.
         *
         * @return the purged at
         */
        public Date getPurgedAt() {
            return JsonValues.date(json, "purged_at");
        }

        /**
         * Returns the content created at.
         *
         * @return the content created at
         */
        public Date getContentCreatedAt() {
            return JsonValues.date(json, "content_created_at");
        }

        /**
         * Returns the content modified at.
         *
         * @return the content modified at
         */
        public Date getContentModifiedAt() {
            return JsonValues.date(json, "content_modified_at");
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
         * Returns the created by.
         *
         * @return the created by
         */
        public BoxUser.Info getCreatedBy() {
            return user("created_by");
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
         * Returns the owned by.
         *
         * @return the owned by
         */
        public BoxUser.Info getOwnedBy() {
            return user("owned_by");
        }

        /**
         * Returns the shared link.
         *
         * @return the shared link
         */
        public BoxSharedLink getSharedLink() {
            final JsonNode node = JsonValues.node(json, "shared_link");
            return node == null ? null : new BoxSharedLink(node);
        }

        /**
         * Returns the parent.
         *
         * @return the parent
         */
        public BoxFolder.Info getParent() {
            final JsonNode node = JsonValues.node(json, "parent");
            return node == null ? null : folder(node);
        }

        /**
         * Returns the ancestor folders, from the root.
         *
         * @return the ancestor folders, from the root
         */
        public List<BoxFolder.Info> getPathCollection() {
            final JsonNode node = JsonValues.node(json, "path_collection");
            if (node == null) {
                return null;
            }
            final List<BoxFolder.Info> pathCollection = new ArrayList<>();
            node.path("entries").forEach(entry -> pathCollection.add(folder(entry)));
            return pathCollection;
        }

        /**
         * Returns the item status.
         *
         * @return the item status
         */
        public String getItemStatus() {
            return JsonValues.text(json, "item_status");
        }

        /**
         * Returns the tags.
         *
         * @return the tags
         */
        public List<String> getTags() {
            return JsonValues.texts(json, "tags");
        }

        /**
         * Returns the collections.
         *
         * @return the collections
         */
        public Iterable<BoxCollection.Info> getCollections() {
            final JsonNode node = JsonValues.node(json, "collections");
            if (node == null) {
                return null;
            }
            final Set<BoxCollection.Info> collections = new LinkedHashSet<>();
            node.forEach(entry -> collections.add(new BoxCollection.Info(entry)));
            return collections;
        }

        /**
         * Returns the download url.
         *
         * @return the download url
         */
        public String getDownloadUrl() {
            return JsonValues.text(json, "download_url");
        }

        private BoxUser.Info user(final String name) {
            final JsonNode node = JsonValues.node(json, name);
            return node == null ? null : new BoxUser.Info(node);
        }

        private BoxFolder.Info folder(final JsonNode node) {
            return new BoxFolder(client, node.path("id").asText()).new Info(node);
        }
    }
}
