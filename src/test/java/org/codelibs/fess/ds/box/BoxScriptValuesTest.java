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
package org.codelibs.fess.ds.box;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Collection;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.codelibs.fess.ds.box.BoxDataStore.DocumentQuality;
import org.codelibs.fess.ds.box.model.BoxCollaboration;
import org.codelibs.fess.ds.box.model.BoxFile;
import org.codelibs.fess.entity.DataStoreParams;
import org.codelibs.fess.helper.FileTypeHelper;
import org.codelibs.fess.helper.SystemHelper;
import org.codelibs.fess.script.javascript.JavaScriptEngine;
import org.codelibs.fess.util.ComponentUtil;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInfo;

/**
 * Pins what a crawl script sees under {@code file}: the property names and value types that the
 * data store offered with Box Java SDK 5, which existing scripts are written against.
 */
public class BoxScriptValuesTest extends UnitDsTestCase {

    /** A file as Box returns it for the default fields. */
    private static final String FILE_JSON = "{" + "\"type\":\"file\",\"id\":\"f1\",\"sequence_id\":\"3\",\"etag\":\"2\",\"sha1\":\"abc\","
            + "\"name\":\"report.pdf\",\"description\":\"yearly\",\"size\":629644,"
            + "\"created_at\":\"2012-12-12T10:53:43-08:00\",\"modified_at\":\"2012-12-12T11:04:26.123-08:00\","
            + "\"trashed_at\":null,\"content_created_at\":\"2012-12-12T18:53:43Z\","
            + "\"path_collection\":{\"total_count\":2,\"entries\":["
            + "{\"type\":\"folder\",\"id\":\"0\",\"sequence_id\":null,\"etag\":null,\"name\":\"All Files\"},"
            + "{\"type\":\"folder\",\"id\":\"d1\",\"sequence_id\":\"1\",\"etag\":\"1\",\"name\":\"Projects\"}]},"
            + "\"created_by\":{\"type\":\"user\",\"id\":\"u1\",\"name\":\"One\",\"login\":\"one@example.com\"},"
            + "\"modified_by\":{\"type\":\"user\",\"id\":\"u2\",\"name\":\"Two\",\"login\":\"two@example.com\"},"
            + "\"owned_by\":{\"type\":\"user\",\"id\":\"u3\",\"name\":\"Three\",\"login\":\"three@example.com\"},"
            + "\"shared_link\":{\"url\":\"https://app.box.com/s/x\",\"download_url\":\"https://dl.boxcloud.com/x\","
            + "\"effective_access\":\"company\",\"access\":\"open\",\"download_count\":4,"
            + "\"permissions\":{\"can_download\":true,\"can_preview\":false}},"
            + "\"parent\":{\"type\":\"folder\",\"id\":\"d1\",\"name\":\"Projects\"},"
            + "\"item_status\":\"active\",\"version_number\":\"2\",\"comment_count\":5,"
            + "\"file_version\":{\"type\":\"file_version\",\"id\":\"v9\",\"sha1\":\"abc\"},"
            + "\"permissions\":{\"can_download\":true,\"can_upload\":false,\"can_preview\":true,\"can_apply_watermark\":true},"
            + "\"tags\":[\"red\",\"blue\"],"
            + "\"lock\":{\"type\":\"lock\",\"id\":\"l1\",\"created_by\":{\"type\":\"user\",\"id\":\"u1\",\"login\":\"one@example.com\"},"
            + "\"expires_at\":\"2030-01-01T00:00:00Z\",\"is_download_prevented\":true},"
            + "\"extension\":\"pdf\",\"is_package\":false,\"has_collaborations\":true," + "\"watermark_info\":{\"is_watermarked\":true},"
            + "\"collections\":[{\"type\":\"collection\",\"id\":\"c1\",\"name\":\"Favorites\",\"collection_type\":\"favorites\"}]}";

    private static final String COLLABORATION_JSON = "{\"type\":\"collaboration\",\"id\":\"co1\",\"status\":\"accepted\","
            + "\"role\":\"viewer\",\"accessible_by\":{\"type\":\"group\",\"id\":\"g1\",\"name\":\"Sales\"},"
            + "\"item\":{\"type\":\"file\",\"id\":\"f1\",\"name\":\"report.pdf\"}}";

    @Override
    public String prepareConfigFile() {
        return "test_app.xml";
    }

    @Override
    public boolean isSuppressTestCaseTransaction() {
        return true;
    }

    @Override
    public void setUp(final TestInfo testInfo) throws Exception {
        super.setUp(testInfo);
        ComponentUtil.register(new SystemHelper(), "systemHelper");
        ComponentUtil.register(new FileTypeHelper(), "fileTypeHelper");
    }

    private Map<String, Object> buildFileMap() {
        final BoxDataStore dataStore = new BoxDataStore() {
            @Override
            protected String getFileMimeType(final BoxFile.Info info) {
                return "application/pdf";
            }

            @Override
            protected String getFileContents(final BoxClient client, final BoxFile file, final BoxFile.Info info, final String downloadURL,
                    final String mimeType, final boolean ignoreError, final DocumentQuality quality) {
                return "the text";
            }
        };
        final BoxClient client = new BoxClient() {
            @Override
            public String getBaseUrl() {
                return "https://app.box.com";
            }

            @Override
            public Collection<BoxCollaboration.Info> getFolderCollaborations(final String folderId) {
                return List.of();
            }

            @Override
            public InputStream getFileInputStream(final BoxFile file) {
                return InputStream.nullInputStream();
            }
        };
        final BoxFile file = new BoxDataStoreTest.FakeBoxFile("f1", FILE_JSON) {
            @Override
            public List<BoxCollaboration.Info> getAllFileCollaborations() {
                return List.of(new BoxCollaboration.Info(COLLABORATION_JSON));
            }
        };
        return dataStore.buildFileMap(new BoxDataStore.Config(new DataStoreParams()), client, new BoxAclResolver(List.of(), null), Map.of(),
                null, null, new DocumentQuality(), file);
    }

    private static Object evaluate(final Map<String, Object> fileMap, final String expression) {
        return new JavaScriptEngine().evaluate(expression, Map.of("file", fileMap));
    }

    private static Date date(final String instant) {
        return Date.from(Instant.parse(instant));
    }

    @Test
    public void test_bundledScriptTemplate() throws IOException {
        final Map<String, Object> fileMap = buildFileMap();
        final Map<String, Object> document = new LinkedHashMap<>();
        try (InputStream in = getClass().getResourceAsStream("/fess_ds_template/BoxDataStore/script.txt")) {
            for (final String line : new String(in.readAllBytes(), StandardCharsets.UTF_8).split("\n")) {
                if (!line.isBlank()) {
                    final int pos = line.indexOf('=');
                    document.put(line.substring(0, pos), evaluate(fileMap, line.substring(pos + 1).trim()));
                }
            }
        }

        assertEquals("https://app.box.com/file/f1", document.get("url"));
        assertEquals("report.pdf", document.get("title"));
        assertEquals("the text", document.get("content"));
        assertEquals("application/pdf", document.get("mimetype"));
        assertNotNull(document.get("filetype"));
        assertEquals("report.pdf", document.get("filename"));
        assertEquals(Long.valueOf(629644L), document.get("content_length"));
        assertEquals(date("2012-12-12T18:53:43Z"), document.get("created"));
        assertEquals(date("2012-12-12T19:04:26.123Z"), document.get("last_modified"));
        assertTrue(String.valueOf(document.get("role")), ((List<?>) document.get("role")).contains("2g1"));
    }

    @Test
    public void test_nestedValuesKeepTheirPropertyNames() {
        final Map<String, Object> fileMap = buildFileMap();

        assertEquals("u1", evaluate(fileMap, "file.created_by.ID"));
        assertEquals("One", evaluate(fileMap, "file.created_by.name"));
        assertEquals("two@example.com", evaluate(fileMap, "file.modified_by.login"));
        assertEquals("three@example.com", evaluate(fileMap, "file.owned_by.login"));
        assertEquals("USER", evaluate(fileMap, "file.owned_by.type.toString()"));
        assertEquals("d1", evaluate(fileMap, "file.parent.ID"));
        assertEquals("Projects", evaluate(fileMap, "file.parent.name"));
        assertEquals("folder", evaluate(fileMap, "file.parent.type"));
        assertEquals("All Files/Projects", evaluate(fileMap, "file.path_collection.stream().map(function(f) { return f.name; })"
                + ".collect(java.util.stream.Collectors.joining('/'))"));
        assertEquals("https://app.box.com/s/x", evaluate(fileMap, "file.shared_link.URL"));
        assertEquals("https://dl.boxcloud.com/x", evaluate(fileMap, "file.shared_link.downloadURL"));
        assertEquals("COMPANY", evaluate(fileMap, "file.shared_link.effectiveAccess.toString()"));
        assertEquals("OPEN", evaluate(fileMap, "file.shared_link.access.name()"));
        assertEquals(Long.valueOf(4L), evaluate(fileMap, "file.shared_link.downloadCount"));
        assertEquals(Boolean.TRUE, evaluate(fileMap, "file.shared_link.permissions.canDownload"));
        assertEquals("[CAN_DOWNLOAD, CAN_PREVIEW]", evaluate(fileMap, "file.permissions.toString()"));
        assertEquals("v9", evaluate(fileMap, "file.file_version.versionID"));
        assertEquals("v9", evaluate(fileMap, "file.file_version.ID"));
        assertEquals("f1", evaluate(fileMap, "file.file_version.fileID"));
        assertEquals("one@example.com", evaluate(fileMap, "file.lock.createdBy.login"));
        assertEquals(date("2030-01-01T00:00:00Z"), evaluate(fileMap, "file.lock.expiresAt"));
        assertEquals(Boolean.TRUE, evaluate(fileMap, "file.lock.isDownloadPrevented"));
        assertEquals("red,blue", evaluate(fileMap, "java.lang.String.join(',', file.tags)"));
        assertEquals("Favorites", evaluate(fileMap, "file.collections.iterator().next().name"));
        assertEquals(Boolean.TRUE, evaluate(fileMap, "file.is_watermark"));
        assertEquals(Boolean.FALSE, evaluate(fileMap, "file.is_package"));
        assertEquals(Long.valueOf(5L), evaluate(fileMap, "file.comment_count"));
        assertNull(evaluate(fileMap, "file.trashed_at"));
        assertEquals(date("2012-12-12T18:53:43Z"), evaluate(fileMap, "file.content_created_at"));
    }

    /** The expressions UPGRADING.md offers in place of ones naming a {@code com.box.sdk} class. */
    @Test
    public void test_replacementsForSdkClassNames() {
        final Map<String, Object> fileMap = buildFileMap();

        assertEquals(Boolean.TRUE, evaluate(fileMap, "file.shared_link.effectiveAccess.name() == 'COMPANY'"));
        assertEquals(Boolean.TRUE, evaluate(fileMap, "file.permissions.toString().contains('CAN_DOWNLOAD')"));
        assertEquals(Boolean.TRUE,
                evaluate(fileMap, "file.permissions.contains(org.codelibs.fess.ds.box.model.BoxFile.Permission.CAN_DOWNLOAD)"));
    }

    @Test
    public void test_fileApi() {
        final Map<String, Object> fileMap = buildFileMap();

        assertEquals("Sales", evaluate(fileMap, "file.api.allFileCollaborations.get(0).accessibleBy.name"));
        assertEquals("VIEWER", evaluate(fileMap, "file.api.allFileCollaborations.get(0).role.toString()"));
        assertEquals("ACCEPTED", evaluate(fileMap, "file.api.allFileCollaborations.get(0).status.toString()"));
        assertEquals("report.pdf", evaluate(fileMap, "file.api.allFileCollaborations.get(0).item.name"));
        assertEquals(List.of("2g1"), evaluate(fileMap, "file.api.collaborationRoles"));
    }
}
