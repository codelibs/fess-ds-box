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
 * A user or a group.
 */
public final class BoxCollaborator {

    private BoxCollaborator() {
    }

    /** The kind of a collaborator. */
    public enum CollaboratorType {
        /** {@code USER}. */
        USER,
        /** {@code GROUP}. */
        GROUP;
    }

    /** The kind of a group. */
    public enum GroupType {
        /** {@code ALL_USERS_GROUP}. */
        ALL_USERS_GROUP,
        /** {@code MANAGED_GROUP}. */
        MANAGED_GROUP;
    }

    /** A collaborator, as it appears in a Box response. */
    public static class Info extends BoxInfo {

        /**
         * Constructs a collaborator.
         *
         * @param json the user or group JSON
         */
        public Info(final String json) {
            this(JsonValues.parse(json));
        }

        /**
         * Constructs a collaborator.
         *
         * @param json the user or group JSON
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
         * Returns the type.
         *
         * @return the type
         */
        public CollaboratorType getType() {
            return JsonValues.constant(CollaboratorType.class, JsonValues.text(json, "type"));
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
         * Returns the login.
         *
         * @return the login
         */
        public String getLogin() {
            return JsonValues.text(json, "login");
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
         * Returns the group type.
         *
         * @return the group type
         */
        public GroupType getGroupType() {
            return JsonValues.constant(GroupType.class, JsonValues.text(json, "group_type"));
        }
    }
}
