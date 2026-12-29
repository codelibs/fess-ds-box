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
 * A collaboration on a file or folder.
 */
public final class BoxCollaboration {

    private BoxCollaboration() {
    }

    /** The status of a collaboration. */
    public enum Status {
        /** {@code ACCEPTED}. */
        ACCEPTED,
        /** {@code PENDING}. */
        PENDING,
        /** {@code REJECTED}. */
        REJECTED;
    }

    /** The role a collaboration grants. */
    public enum Role {
        /** {@code EDITOR}. */
        EDITOR,
        /** {@code VIEWER}. */
        VIEWER,
        /** {@code PREVIEWER}. */
        PREVIEWER,
        /** {@code UPLOADER}. */
        UPLOADER,
        /** {@code PREVIEWER_UPLOADER}. */
        PREVIEWER_UPLOADER,
        /** {@code VIEWER_UPLOADER}. */
        VIEWER_UPLOADER,
        /** {@code CO_OWNER}. */
        CO_OWNER,
        /** {@code OWNER}. */
        OWNER;
    }

    /**
     * A collaboration, as it appears in a Box response. A status or role this class does not know
     * is null, so that it grants nothing.
     */
    public static class Info extends BoxInfo {

        /**
         * Constructs a collaboration.
         *
         * @param json the collaboration JSON
         */
        public Info(final String json) {
            this(JsonValues.parse(json));
        }

        /**
         * Constructs a collaboration.
         *
         * @param json the collaboration JSON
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
         * Returns the status.
         *
         * @return the status
         */
        public Status getStatus() {
            return JsonValues.constant(Status.class, JsonValues.text(json, "status"));
        }

        /**
         * Returns the role.
         *
         * @return the role
         */
        public Role getRole() {
            return JsonValues.constant(Role.class, JsonValues.text(json, "role"));
        }

        /**
         * Returns the accessible by.
         *
         * @return the accessible by
         */
        public BoxCollaborator.Info getAccessibleBy() {
            final JsonNode node = JsonValues.node(json, "accessible_by");
            if (node == null) {
                return null;
            }
            return switch (node.path("type").asText()) {
            case "user" -> new BoxUser.Info(node);
            case "group" -> new BoxCollaborator.Info(node);
            default -> null;
            };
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
         * Returns the expires at.
         *
         * @return the expires at
         */
        public Date getExpiresAt() {
            return JsonValues.date(json, "expires_at");
        }

        /**
         * Returns the acknowledged at.
         *
         * @return the acknowledged at
         */
        public Date getAcknowledgedAt() {
            return JsonValues.date(json, "acknowledged_at");
        }

        /**
         * Returns whether the collaborator can see the parent folders.
         *
         * @return whether the collaborator can see the parent folders
         */
        public boolean getCanViewPath() {
            return json.path("can_view_path").asBoolean();
        }

        /**
         * Returns whether the collaboration is access only.
         *
         * @return whether the collaboration is access only
         */
        public boolean getIsAccessOnly() {
            return json.path("is_access_only").asBoolean();
        }

        /**
         * Returns the invite email.
         *
         * @return the invite email
         */
        public String getInviteEmail() {
            return JsonValues.text(json, "invite_email");
        }

        /**
         * Returns the item.
         *
         * @return the item
         */
        public BoxItem.Info getItem() {
            final JsonNode node = JsonValues.node(json, "item");
            if (node == null) {
                return null;
            }
            final String id = node.path("id").asText();
            return switch (node.path("type").asText()) {
            case "file" -> new BoxFile(null, id).new Info(node);
            case "folder" -> new BoxFolder(null, id).new Info(node);
            default -> new BoxItem(null, id).new Info(node);
            };
        }
    }
}
