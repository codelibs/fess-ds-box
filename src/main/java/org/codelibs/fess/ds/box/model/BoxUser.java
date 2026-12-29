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
 * A Box user.
 */
public final class BoxUser {

    private BoxUser() {
    }

    /** A user, as it appears in a Box response. */
    public static class Info extends BoxCollaborator.Info {

        /**
         * Constructs a user.
         *
         * @param json the user JSON
         */
        public Info(final String json) {
            super(json);
        }

        /**
         * Constructs a user.
         *
         * @param json the user JSON
         */
        public Info(final JsonNode json) {
            super(json);
        }
    }
}
