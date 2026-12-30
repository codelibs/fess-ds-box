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

import org.codelibs.fess.mylasta.direction.FessConfig;
import org.codelibs.fess.crawler.extractor.ExtractorBuilder;
import org.codelibs.fess.crawler.exception.ExtractException;
import org.codelibs.fess.crawler.entity.ExtractData;
import java.util.function.UnaryOperator;
import java.util.HashSet;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.io.ByteArrayInputStream;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.net.MalformedURLException;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.codelibs.core.exception.InterruptedRuntimeException;
import org.codelibs.fess.Constants;
import org.codelibs.fess.app.service.FailureUrlService;
import org.codelibs.fess.crawler.exception.CrawlingAccessException;
import org.codelibs.fess.crawler.extractor.ExtractorFactory;
import org.codelibs.fess.crawler.extractor.impl.TikaExtractor;
import org.codelibs.fess.crawler.filter.UrlFilter;
import org.codelibs.fess.ds.box.UnitDsTestCase;
import org.codelibs.fess.ds.box.model.BoxCollaboration;
import org.codelibs.fess.ds.box.model.BoxFile;
import org.codelibs.fess.ds.box.model.BoxFolder;
import org.codelibs.fess.ds.box.model.BoxItem;
import org.codelibs.fess.ds.box.model.BoxUser;
import org.codelibs.fess.ds.callback.IndexUpdateCallback;
import org.codelibs.fess.entity.DataStoreParams;
import org.codelibs.fess.exception.DataStoreCrawlingException;
import org.codelibs.fess.exception.DataStoreException;
import org.codelibs.fess.helper.CrawlerStatsHelper;
import org.codelibs.fess.helper.CrawlerStatsHelper.StatsKeyObject;
import org.codelibs.fess.helper.FileTypeHelper;
import org.codelibs.fess.helper.PermissionHelper;
import org.codelibs.fess.helper.SystemHelper;
import org.codelibs.fess.opensearch.config.exentity.CrawlingConfig;
import org.codelibs.fess.opensearch.config.exentity.DataConfig;
import org.codelibs.fess.opensearch.config.exentity.FailureUrl;
import org.codelibs.fess.script.ScriptEngineFactory;
import org.codelibs.fess.util.ComponentUtil;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInfo;

import com.box.sdkgen.box.errors.BoxAPIError;
import com.box.sdkgen.box.errors.RequestInfo;
import com.box.sdkgen.box.errors.ResponseInfo;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

public class BoxDataStoreTest extends UnitDsTestCase {

    private static final Logger logger = LogManager.getLogger(BoxDataStoreTest.class);

    private BoxDataStore dataStore;

    @Override
    public String prepareConfigFile() {
        return "test_app.xml";
    }

    @Override
    public boolean isSuppressTestCaseTransaction() {
        return true;
    }

    @Override
    public void setUp(TestInfo testInfo) throws Exception {
        super.setUp(testInfo);
        dataStore = new BoxDataStore();
    }

    @Override
    public void tearDown(TestInfo testInfo) throws Exception {
        ComponentUtil.setFessConfig(null);
        super.tearDown(testInfo);
    }

    @Test
    public void test_getName() {
        assertEquals("Box", dataStore.getName());
    }

    @Test
    public void test_getPath_includesFileName() {
        // include_pattern / exclude_pattern are matched against this value, so the
        // file name has to be part of it or no pattern can ever select by name.
        assertEquals("All Files/Projects/report.pdf", BoxDataStore.buildPath(List.of("All Files", "Projects"), "report.pdf"));
        assertEquals("report.pdf", BoxDataStore.buildPath(List.of(), "report.pdf"));
        assertEquals("report.pdf", BoxDataStore.buildPath(null, "report.pdf"));
    }

    @Test
    public void test_Config_defaultValues() {
        final DataStoreParams paramMap = new DataStoreParams();
        final TestableBoxDataStore testDataStore = new TestableBoxDataStore();
        final Object config = testDataStore.createConfig(paramMap);

        assertNotNull(config);
        // Verify that config was created successfully with defaults
        assertTrue(config.toString().contains("maxSize=10000000"));
        assertTrue(config.toString().contains("ignoreError=true"));
        assertTrue(config.toString().contains("ignoreFolder=true"));
        assertTrue(config.toString().contains("supportedMimeTypes=[.*]"));
    }

    @Test
    public void test_Config_customMaxSize() {
        final DataStoreParams paramMap = new DataStoreParams();
        paramMap.put("max_size", "20000000");
        final TestableBoxDataStore testDataStore = new TestableBoxDataStore();
        final Object config = testDataStore.createConfig(paramMap);

        assertNotNull(config);
        assertTrue(config.toString().contains("maxSize=20000000"));
    }

    @Test
    public void test_Config_invalidMaxSize() {
        final DataStoreParams paramMap = new DataStoreParams();
        paramMap.put("max_size", "invalid");
        final TestableBoxDataStore testDataStore = new TestableBoxDataStore();
        final Object config = testDataStore.createConfig(paramMap);

        assertNotNull(config);
        // Should fall back to default
        assertTrue(config.toString().contains("maxSize=10000000"));
    }

    @Test
    public void test_Config_customFields() {
        final DataStoreParams paramMap = new DataStoreParams();
        paramMap.put("fields", "id,name,size");
        final TestableBoxDataStore testDataStore = new TestableBoxDataStore();
        final Object config = testDataStore.createConfig(paramMap);

        assertNotNull(config);
        assertTrue(config.toString().contains("fields=[id, name, size]"));
    }

    @Test
    public void test_Config_ignoreError() {
        final DataStoreParams paramMap = new DataStoreParams();
        paramMap.put("ignore_error", "false");
        final TestableBoxDataStore testDataStore = new TestableBoxDataStore();
        final Object config = testDataStore.createConfig(paramMap);

        assertNotNull(config);
        assertTrue(config.toString().contains("ignoreError=false"));
    }

    @Test
    public void test_Config_ignoreFolder_defaultsTrue() {
        // A test that only asserts toString() passes whether or not the field is actually
        // wired to anything, so assert the field itself.
        final DataStoreParams paramMap = new DataStoreParams();
        final TestableBoxDataStore testDataStore = new TestableBoxDataStore();
        final BoxDataStore.Config config = (BoxDataStore.Config) testDataStore.createConfig(paramMap);

        assertTrue(config.ignoreFolder);
    }

    @Test
    public void test_Config_ignoreFolder() {
        final DataStoreParams paramMap = new DataStoreParams();
        paramMap.put("ignore_folder", "false");
        final TestableBoxDataStore testDataStore = new TestableBoxDataStore();
        final BoxDataStore.Config config = (BoxDataStore.Config) testDataStore.createConfig(paramMap);

        assertFalse(config.ignoreFolder);
    }

    @Test
    public void test_Config_supportedMimeTypes() {
        final DataStoreParams paramMap = new DataStoreParams();
        paramMap.put("supported_mimetypes", "application/pdf,text/plain");
        final TestableBoxDataStore testDataStore = new TestableBoxDataStore();
        final Object config = testDataStore.createConfig(paramMap);

        assertNotNull(config);
        assertTrue(config.toString().contains("supportedMimeTypes=[application/pdf, text/plain]"));
    }

    @Test
    public void test_Config_defaultAwaitTimeout() {
        final DataStoreParams paramMap = new DataStoreParams();
        final TestableBoxDataStore testDataStore = new TestableBoxDataStore();
        final Object config = testDataStore.createConfig(paramMap);

        assertNotNull(config);
        assertTrue(config.toString().contains("awaitTimeout=60}"));
    }

    @Test
    public void test_Config_customAwaitTimeout() {
        final DataStoreParams paramMap = new DataStoreParams();
        paramMap.put("thread_pool_await_timeout", "120");
        final TestableBoxDataStore testDataStore = new TestableBoxDataStore();
        final Object config = testDataStore.createConfig(paramMap);

        assertNotNull(config);
        assertTrue(config.toString().contains("awaitTimeout=120}"));
    }

    @Test
    public void test_Config_invalidAwaitTimeout() {
        final DataStoreParams paramMap = new DataStoreParams();
        paramMap.put("thread_pool_await_timeout", "invalid");
        final TestableBoxDataStore testDataStore = new TestableBoxDataStore();
        final Object config = testDataStore.createConfig(paramMap);

        assertNotNull(config);
        // Should fall back to default
        assertTrue(config.toString().contains("awaitTimeout=60}"));
    }

    @Test
    public void test_Config_zeroOrNegativeAwaitTimeout() {
        final TestableBoxDataStore testDataStore = new TestableBoxDataStore();

        final DataStoreParams zeroParamMap = new DataStoreParams();
        zeroParamMap.put("thread_pool_await_timeout", "0");
        // 0 would make awaitTermination() return immediately, dropping every queued file.
        // awaitTimeout is the last field in toString(), so anchor on the closing brace to
        // avoid "1" spuriously matching a value like "10".
        assertTrue(testDataStore.createConfig(zeroParamMap).toString().contains("awaitTimeout=1}"));

        final DataStoreParams negativeParamMap = new DataStoreParams();
        negativeParamMap.put("thread_pool_await_timeout", "-5");
        assertTrue(testDataStore.createConfig(negativeParamMap).toString().contains("awaitTimeout=1}"));
    }

    @Test
    public void test_defaultFields_containsEveryMappedField() {
        final List<String> fields = Arrays.asList(BoxDataStore.DEFAULT_FIELDS);
        // Every field storeFile maps must be requested. Box returns only the
        // fields asked for, so dropping one turns its mapped value null with
        // no error to show for it.
        for (final String required : new String[] { "type", "id", "etag", "sha1", "name", "description", "size", "path_collection",
                "created_at", "modified_at", "trashed_at", "purged_at", "content_created_at", "content_modified_at", "created_by",
                "modified_by", "owned_by", "shared_link", "parent", "item_status", "sequence_id", "file_version", "version_number",
                "comment_count", "permissions", "tags", "lock", "extension", "is_package", "has_collaborations", "watermark_info",
                "collections" }) {
            assertTrue(required + " must be requested via fields", fields.contains(required));
        }
    }

    @Test
    public void test_defaultFields_omitsRepresentations() {
        // The SDK populates representations only through
        // BoxFile#getInfoWithRepresentations(repHints, fields), which sends the X-Rep-Hints header
        // Box requires; buildFileMap calls the plain getInfo(fields), which never sends it.
        // Requesting the field therefore inflates every GET /files/{id} response for a value that
        // can never arrive - and nothing maps it any more.
        assertFalse("representations cannot be populated by getInfo(fields), so it must not be requested",
                Arrays.asList(BoxDataStore.DEFAULT_FIELDS).contains("representations"));
    }

    @Test
    public void test_getBaseUrl() {
        final MockBoxClient mockClient = new MockBoxClient();
        mockClient.setBaseUrl("https://app.box.com");

        assertEquals("https://app.box.com", mockClient.getBaseUrl());

        mockClient.setBaseUrl("https://custom.box.com");
        assertEquals("https://custom.box.com", mockClient.getBaseUrl());
    }

    @Test
    public void test_getBoxNoteContents() throws Exception {
        final String jsonContent = "{\"atext\":{\"text\":\"This is a test box note content\"}}";
        final InputStream inputStream = new ByteArrayInputStream(jsonContent.getBytes(StandardCharsets.UTF_8));

        final TestableBoxDataStore testDataStore = new TestableBoxDataStore();
        final String content = testDataStore.callGetBoxNoteContents(inputStream);

        assertEquals("This is a test box note content", content);
    }

    @Test
    public void test_getBoxNoteContents_proseMirror() throws Exception {
        final String json = """
                {"doc":{"type":"doc","content":[
                  {"type":"paragraph","content":[{"type":"text","text":"new format"}]}
                ]}}
                """;
        try (InputStream in = new ByteArrayInputStream(json.getBytes(StandardCharsets.UTF_8))) {
            assertEquals("new format", new TestableBoxDataStore().callGetBoxNoteContents(in));
        }
    }

    @Test
    public void test_newFixedThreadPool() {
        final TestableBoxDataStore testDataStore = new TestableBoxDataStore();
        final java.util.concurrent.ExecutorService executor = testDataStore.callNewFixedThreadPool(4);

        assertNotNull(executor);
        executor.shutdown();
    }

    @Test
    public void test_getNumberOfThreads_clampsToAvailableProcessors() {
        final int max = Runtime.getRuntime().availableProcessors() * 2;
        final DataStoreParams paramMap = new DataStoreParams();

        paramMap.put("number_of_threads", "1");
        assertEquals(1, dataStore.getNumberOfThreads(paramMap));

        paramMap.put("number_of_threads", String.valueOf(max + 100));
        assertEquals(max, dataStore.getNumberOfThreads(paramMap));

        paramMap.put("number_of_threads", "0");
        assertEquals(1, dataStore.getNumberOfThreads(paramMap));

        paramMap.put("number_of_threads", "-5");
        assertEquals(1, dataStore.getNumberOfThreads(paramMap));

        paramMap.put("number_of_threads", "not a number");
        assertEquals(1, dataStore.getNumberOfThreads(paramMap));
    }

    @Test
    public void test_storeData() {
        // need src/test/resources/config.json
        final Map<String, String> config = getConfig();
        if (config == null) {
            return;
        }

        ComponentUtil.register(new FileTypeHelper(), "fileTypeHelper");
        ComponentUtil.register(new ExtractorFactory(), "extractorFactory");
        final TikaExtractor tikaExtractor = new TikaExtractor();
        tikaExtractor.init();
        ComponentUtil.register(tikaExtractor, "tikaExtractor");

        final DataConfig dataConfig = new DataConfig();
        final DataStoreParams paramMap = new DataStoreParams();
        config.entrySet().stream().forEach(e -> paramMap.put(e.getKey(), e.getValue()));
        final Map<String, String> scriptMap = new HashMap<>();
        final Map<String, Object> defaultDataMap = new HashMap<>();

        dataStore.storeData(dataConfig, new TestCallback() {
            @Override
            public void test(final DataStoreParams paramMap, final Map<String, Object> dataMap) {
                logger.debug(dataMap.toString());
            }
        }, paramMap, scriptMap, defaultDataMap);
    }

    @Test
    public void test_createResultMap_redactsCredentials() {
        final DataStoreParams paramMap = new DataStoreParams();
        paramMap.put("client_id", "the-client-id");
        paramMap.put("client_secret", "the-client-secret");
        paramMap.put("public_key_id", "the-public-key-id");
        paramMap.put("private_key", "-----BEGIN ENCRYPTED PRIVATE KEY-----");
        paramMap.put("passphrase", "the-passphrase");
        paramMap.put("enterprise_id", "the-enterprise-id");
        paramMap.put("proxy_password", "the-proxy-password");
        paramMap.put("max_size", "12345");

        final Map<String, Object> resultMap = dataStore.createResultMap(paramMap);

        assertNull(resultMap.get("client_id"));
        assertNull(resultMap.get("client_secret"));
        assertNull(resultMap.get("public_key_id"));
        assertNull(resultMap.get("private_key"));
        assertNull(resultMap.get("passphrase"));
        assertNull(resultMap.get("enterprise_id"));
        assertNull(resultMap.get("proxy_password"));
        assertEquals("12345", resultMap.get("max_size"));
    }

    @Test
    public void test_boxFileAPI_loadsCollaborationsOnlyWhenAsked() {
        // file.api is put on every file document, but only a script that actually calls it needs
        // the collaborations. Loading them in the constructor issued one extra
        // GET /files/{id}/collaborations per file whenever debug logging was on - and it is on in
        // this test environment, so an eager load would show up here as a non-zero count.
        assertTrue("this test is only meaningful while debug logging is enabled",
                LogManager.getLogger(BoxDataStore.class).isDebugEnabled());
        final FakeBoxFile file = new FakeBoxFile("file-1", "{\"type\":\"file\",\"id\":\"file-1\"}");

        final BoxDataStore.BoxFileAPI api = new BoxDataStore.BoxFileAPI(file);

        assertEquals("constructing file.api must not issue a collaborations request", 0, file.collaborationCalls);

        api.getAllFileCollaborations();

        assertEquals("the first script-level use must load them lazily", 1, file.collaborationCalls);
    }

    @Test
    public void test_markCrawled_returnsTrueOnlyOnce() {
        final Set<String> crawledIds = ConcurrentHashMap.newKeySet();

        assertTrue(dataStore.markCrawled(crawledIds, "111"));
        assertFalse(dataStore.markCrawled(crawledIds, "111"));
        assertFalse(dataStore.markCrawled(crawledIds, "111"));
        assertTrue(dataStore.markCrawled(crawledIds, "222"));
    }

    @Test
    public void test_markCrawled_isThreadSafe() throws Exception {
        final int threads = 16;
        final int rounds = 50;
        final ExecutorService pool = Executors.newFixedThreadPool(threads);
        try {
            for (int round = 0; round < rounds; round++) {
                final Set<String> crawledIds = ConcurrentHashMap.newKeySet();
                final CountDownLatch start = new CountDownLatch(1);
                final AtomicInteger accepted = new AtomicInteger();
                for (int i = 0; i < threads; i++) {
                    pool.execute(() -> {
                        try {
                            start.await();
                        } catch (final InterruptedException e) {
                            Thread.currentThread().interrupt();
                            return;
                        }
                        if (dataStore.markCrawled(crawledIds, "same")) {
                            accepted.incrementAndGet();
                        }
                    });
                }
                start.countDown();
                Thread.sleep(10);
                org.junit.jupiter.api.Assertions.assertEquals(1, accepted.get(), "round " + round + ": exactly one thread must win");
            }
            pool.shutdown();
            assertTrue(pool.awaitTermination(30, TimeUnit.SECONDS));
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    public void test_releaseCrawled_allowsReCrawl() {
        final Set<String> crawledIds = ConcurrentHashMap.newKeySet();

        // First crawl succeeds
        assertTrue(dataStore.markCrawled(crawledIds, "111"));
        // Second attempt fails (already claimed)
        assertFalse(dataStore.markCrawled(crawledIds, "111"));
        // Release it
        dataStore.releaseCrawled(crawledIds, "111");
        // Now it can be crawled again
        assertTrue(dataStore.markCrawled(crawledIds, "111"));
    }

    @Test
    public void test_releaseCrawled_isHarmlessIfNeverClaimed() {
        final Set<String> crawledIds = ConcurrentHashMap.newKeySet();

        // Release an id that was never claimed — must be harmless
        dataStore.releaseCrawled(crawledIds, "never-claimed");
        // Should be able to claim it normally
        assertTrue(dataStore.markCrawled(crawledIds, "never-claimed"));
    }

    @Test
    public void test_getFileContents_swallowedExtractionFailure_setsContentDegraded() {
        // ignoreError=true makes the guard short-circuit before FessConfig is ever consulted,
        // so this drives the real catch branch of getFileContents without a container.
        final BoxFile file = new BoxFile(null, "file-1");
        final BoxFile.Info info = file.new Info("{\"name\":\"test.txt\"}");
        final BoxDataStore.DocumentQuality quality = new BoxDataStore.DocumentQuality();
        final ThrowingContentBoxClient client = new ThrowingContentBoxClient();

        final String content =
                dataStore.getFileContents(client, file, info, "https://app.box.com/download/file-1", "text/plain", true, quality);

        assertEquals("", content);
        assertTrue("a swallowed extraction failure must degrade the document's content", quality.contentDegraded);
    }

    @Test
    public void test_getFileContents_genuinelyEmptyBoxNote_leavesContentDegradedFalse() throws Exception {
        // A .boxnote whose payload has neither "doc" nor "atext" parses to an empty string
        // without throwing: this is the constraint that stops every empty file being
        // reprocessed once per collaborator.
        final BoxFile file = new BoxFile(null, "file-1");
        final BoxFile.Info info = file.new Info("{\"name\":\"empty.boxnote\"}");
        final BoxDataStore.DocumentQuality quality = new BoxDataStore.DocumentQuality();
        final EmptyBoxNoteBoxClient client = new EmptyBoxNoteBoxClient();

        final String content =
                dataStore.getFileContents(client, file, info, "https://app.box.com/download/file-1", "text/plain", true, quality);

        assertEquals("", content);
        assertFalse("a genuinely empty extraction must not be treated as degraded", quality.contentDegraded);
    }

    @Test
    public void test_storeFile_swallowedContentFailure_indexesDegradedDocumentAndReleasesClaim() {
        // Reaching storeFile's success path needs a few container components that convention.xml
        // does not auto-provide in this narrow test classpath (confirmed by probing
        // ComponentUtil.getComponent(MimeTypeHelper.class) and ComponentUtil.getCrawlerStatsHelper(),
        // both of which throw ComponentNotFoundException here). FessConfig, used at the baseRoles
        // line, *is* auto-provided (FessConfigImpl loads fess_config.properties bundled in the fess
        // jar dependency). MimeTypeHelper is avoided by overriding getFileMimeType in
        // RecordingBoxDataStore; CrawlerStatsHelper and SystemHelper (CrawlerStatsHelper.done()'s
        // error-logging path calls ComponentUtil.getSystemHelper() for a timestamp) are registered
        // as bare instances - neither needs its @PostConstruct init() for what this test exercises.
        // Everything else - Config, BoxAclResolver, the release wiring itself - is real, unstubbed
        // production code.
        ComponentUtil.register(new SystemHelper(), "systemHelper");
        final CrawlerStatsHelper crawlerStatsHelper = new CrawlerStatsHelper();
        crawlerStatsHelper.init();
        ComponentUtil.register(crawlerStatsHelper, "crawlerStatsHelper");
        ComponentUtil.register(new FileTypeHelper(), "fileTypeHelper");

        final RecordingBoxDataStore recordingStore = new RecordingBoxDataStore();
        final Set<String> crawledIds = ConcurrentHashMap.newKeySet();
        final String fileKey = BoxDataStore.itemKey(BoxClient.ITEM_TYPE_FILE, "file-1");
        recordingStore.markCrawled(crawledIds, fileKey);

        final String infoJson = "{\"type\":\"file\",\"id\":\"file-1\",\"name\":\"test.txt\",\"size\":100,"
                + "\"has_collaborations\":false,\"path_collection\":{\"total_count\":0,\"entries\":[]}}";
        final FakeBoxFile file = new FakeBoxFile("file-1", infoJson);
        final ThrowingContentBoxClient client = new ThrowingContentBoxClient();
        final BoxAclResolver aclResolver = new BoxAclResolver(List.of(), null);
        final DataConfig dataConfig = new DataConfig();
        final DataStoreParams paramMap = new DataStoreParams();
        final BoxDataStore.Config config = new BoxDataStore.Config(paramMap);
        final Map<String, String> scriptMap = new HashMap<>();
        final Map<String, Object> defaultDataMap = new HashMap<>();
        final List<Map<String, Object>> stored = new ArrayList<>();
        final IndexUpdateCallback callback = new TestCallback() {
            @Override
            void test(final DataStoreParams p, final Map<String, Object> dataMap) {
                stored.add(dataMap);
            }
        };

        recordingStore.storeFile(dataConfig, callback, config, paramMap, scriptMap, defaultDataMap, client, aclResolver, crawledIds, file);

        assertEquals("a degraded document must still be indexed, not dropped", 1, stored.size());
        assertFalse("a degraded outcome must release the claim so a later collaborator can retry", crawledIds.contains(fileKey));
        assertEquals("releaseCrawled must be called for the degraded file", List.of(fileKey), recordingStore.releasedIds);
    }

    @Test
    public void test_storeFile_statsKeyUsesBareIdWhileDedupClaimStaysNamespaced() {
        // The crawler_stats key is a published format: master emitted the bare Box id, and the
        // namespaced "file:<id>" key this branch introduced for the dedup claim must not leak
        // into it. Both are pinned here so neither can drift onto the other.
        ComponentUtil.register(new SystemHelper(), "systemHelper");
        final CrawlerStatsHelper crawlerStatsHelper = new CrawlerStatsHelper();
        crawlerStatsHelper.init();
        ComponentUtil.register(crawlerStatsHelper, "crawlerStatsHelper");
        ComponentUtil.register(new FileTypeHelper(), "fileTypeHelper");

        final RecordingBoxDataStore recordingStore = new RecordingBoxDataStore();
        final Set<String> crawledIds = ConcurrentHashMap.newKeySet();
        final String fileKey = BoxDataStore.itemKey(BoxClient.ITEM_TYPE_FILE, "file-1");
        recordingStore.markCrawled(crawledIds, fileKey);

        final String infoJson = "{\"type\":\"file\",\"id\":\"file-1\",\"name\":\"test.txt\",\"size\":100,"
                + "\"has_collaborations\":false,\"path_collection\":{\"total_count\":0,\"entries\":[]}}";
        final FakeBoxFile file = new FakeBoxFile("file-1", infoJson);
        // A swallowed content failure, so the run also reaches the claim release below.
        final ThrowingContentBoxClient client = new ThrowingContentBoxClient();
        final BoxAclResolver aclResolver = new BoxAclResolver(List.of(), null);
        final DataStoreParams paramMap = new DataStoreParams();
        final BoxDataStore.Config config = new BoxDataStore.Config(paramMap);

        final List<DataStoreParams> storedParams = new ArrayList<>();
        recordingStore.storeFile(new DataConfig(), new TestCallback() {
            @Override
            void test(final DataStoreParams p, final Map<String, Object> dataMap) {
                storedParams.add(p);
            }
        }, config, paramMap, new HashMap<>(), new HashMap<>(), client, aclResolver, crawledIds, file);

        // Read the key back from the parameters the callback was actually handed, not from the
        // shared map: the shared map is exactly where it must no longer be written.
        assertEquals("the degraded document is still stored, so there is one set of parameters to read", 1, storedParams.size());
        final Object statsKey = storedParams.get(0).get(Constants.CRAWLER_STATS_KEY);
        assertNotNull("storeItem must publish a stats key", statsKey);
        assertEquals("crawler_stats must keep the bare Box id it carried before the dedup key existed", "file-1",
                ((StatsKeyObject) statsKey).getId());
        assertNull("the stats key belongs on the per-document copy, never on the map the workers share",
                paramMap.get(Constants.CRAWLER_STATS_KEY));
        assertEquals("the dedup claim must stay namespaced", List.of(fileKey), recordingStore.releasedIds);
    }

    @Test
    public void test_storeFolder_statsKeyUsesBareIdWhileDedupClaimStaysNamespaced() {
        ComponentUtil.register(new SystemHelper(), "systemHelper");
        final CrawlerStatsHelper crawlerStatsHelper = new CrawlerStatsHelper();
        crawlerStatsHelper.init();
        ComponentUtil.register(crawlerStatsHelper, "crawlerStatsHelper");

        final RecordingBoxDataStore recordingStore = new RecordingBoxDataStore();
        final Set<String> crawledIds = ConcurrentHashMap.newKeySet();
        final String folderKey = BoxDataStore.itemKey(BoxClient.ITEM_TYPE_FOLDER, "folder-1");
        recordingStore.markCrawled(crawledIds, folderKey);

        final String infoJson = "{\"type\":\"folder\",\"id\":\"folder-1\",\"name\":\"Projects\","
                + "\"path_collection\":{\"total_count\":0,\"entries\":[]}}";
        final FakeBoxFolder folder = new FakeBoxFolder("folder-1", infoJson);
        // A failing folder collaboration lookup, so the run also reaches the claim release below.
        final BoxClient client = new MockBoxClient() {
            @Override
            public Collection<BoxCollaboration.Info> getFolderCollaborations(final String folderId) {
                throw new RuntimeException("simulated folder collaboration lookup failure");
            }
        };
        final BoxAclResolver aclResolver = new BoxAclResolver(List.of(), null);
        final DataStoreParams paramMap = new DataStoreParams();
        final BoxDataStore.Config config = new BoxDataStore.Config(paramMap);

        final List<DataStoreParams> storedParams = new ArrayList<>();
        recordingStore.storeFolder(new DataConfig(), new TestCallback() {
            @Override
            void test(final DataStoreParams p, final Map<String, Object> dataMap) {
                storedParams.add(p);
            }
        }, config, paramMap, new HashMap<>(), new HashMap<>(), client, aclResolver, crawledIds, folder);

        assertEquals("the degraded document is still stored, so there is one set of parameters to read", 1, storedParams.size());
        final Object statsKey = storedParams.get(0).get(Constants.CRAWLER_STATS_KEY);
        assertNotNull("storeItem must publish a stats key", statsKey);
        assertEquals("crawler_stats must keep the bare Box id", "folder-1", ((StatsKeyObject) statsKey).getId());
        assertNull("the stats key belongs on the per-document copy, never on the map the workers share",
                paramMap.get(Constants.CRAWLER_STATS_KEY));
        assertEquals("the dedup claim must stay namespaced", List.of(folderKey), recordingStore.releasedIds);
    }

    // --- newStatsParams: the crawler stats key belongs to one document, not to the shared map ---

    /**
     * {@code newStatsParams} copies rather than mutates, which is the property the end-to-end
     * tests below rest on.
     */
    @Test
    public void test_newStatsParams_copiesRatherThanMutating() {
        final DataStoreParams paramMap = new DataStoreParams();
        paramMap.put("root_folder_id", "999");
        final StatsKeyObject statsKey = new StatsKeyObject("file-1");

        final DataStoreParams localParams = dataStore.newStatsParams(paramMap, statsKey);

        assertNotSame("a copy, not the same instance", paramMap, localParams);
        assertNull("the original must not gain the key", paramMap.get(Constants.CRAWLER_STATS_KEY));
        assertSame("the copy carries the key it was given", statsKey, localParams.get(Constants.CRAWLER_STATS_KEY));
        // newInstance() copies the contents, so the ordinary parameters a callback or an ingester
        // reads are still there -- the copy is not an empty map holding one key.
        assertEquals("the copy carries the original's entries", "999", localParams.getAsString("root_folder_id"));

        // A second copy of the same original is independent of the first, which is what makes
        // concurrent workers safe rather than merely differently ordered.
        final StatsKeyObject other = new StatsKeyObject("file-2");
        final DataStoreParams otherParams = dataStore.newStatsParams(paramMap, other);
        assertSame("the first copy keeps its own key", statsKey, localParams.get(Constants.CRAWLER_STATS_KEY));
        assertSame("the second copy carries its own key", other, otherParams.get(Constants.CRAWLER_STATS_KEY));
    }

    /**
     * Two documents crawled through one shared parameter map each arrive at the callback with
     * their own parameter instance and their own stats key, and the shared map is never written.
     *
     * <p>
     * This deliberately does not raise {@code number_of_threads}: a race reproduces unreliably,
     * whereas "the shared map was never written to" and "each document brought its own instance"
     * are exact properties that hold at any thread count and fail deterministically the moment a
     * direct {@code paramMap.put} comes back.
     * </p>
     */
    @Test
    public void test_storeItem_eachDocumentGetsItsOwnParamsAndTheSharedMapIsUntouched() {
        ComponentUtil.register(new SystemHelper(), "systemHelper");
        final CrawlerStatsHelper crawlerStatsHelper = new CrawlerStatsHelper();
        crawlerStatsHelper.init();
        ComponentUtil.register(crawlerStatsHelper, "crawlerStatsHelper");
        ComponentUtil.register(new FileTypeHelper(), "fileTypeHelper");

        final RecordingBoxDataStore recordingStore = new RecordingBoxDataStore();
        final Set<String> crawledIds = ConcurrentHashMap.newKeySet();
        final ThrowingContentBoxClient client = new ThrowingContentBoxClient();
        final BoxAclResolver aclResolver = new BoxAclResolver(List.of(), null);
        final DataStoreParams paramMap = new DataStoreParams();
        paramMap.put("root_folder_id", "999");
        final BoxDataStore.Config config = new BoxDataStore.Config(paramMap);

        final List<DataStoreParams> storedParams = new ArrayList<>();
        final IndexUpdateCallback callback = new TestCallback() {
            @Override
            void test(final DataStoreParams p, final Map<String, Object> dataMap) {
                // Deliberately the live reference, not a copy: the point of recording it is to
                // let the assertions below name which instance arrived.
                storedParams.add(p);
            }
        };

        for (final String id : List.of("file-1", "file-2")) {
            final String infoJson = "{\"type\":\"file\",\"id\":\"" + id + "\",\"name\":\"" + id + ".txt\",\"size\":100,"
                    + "\"has_collaborations\":false,\"path_collection\":{\"total_count\":0,\"entries\":[]}}";
            recordingStore.storeFile(new DataConfig(), callback, config, paramMap, new HashMap<>(), new HashMap<>(), client, aclResolver,
                    crawledIds, new FakeBoxFile(id, infoJson));
        }

        assertNull("the stats key must never be written to the map the worker threads share", paramMap.get(Constants.CRAWLER_STATS_KEY));

        assertEquals("both documents reach the callback", 2, storedParams.size());
        assertNotSame("the two documents must not share one parameter instance", storedParams.get(0), storedParams.get(1));

        final String[] expectedIds = { "file-1", "file-2" };
        for (int i = 0; i < storedParams.size(); i++) {
            final DataStoreParams localParams = storedParams.get(i);
            assertNotSame("callback.store must receive the copy, not the shared instance", paramMap, localParams);

            final Object value = localParams.get(Constants.CRAWLER_STATS_KEY);
            assertNotNull("the copy must still carry the stats key the callback contract expects", value);
            assertTrue("the stats key must be a StatsKeyObject, not its toString", value instanceof StatsKeyObject);
            assertEquals("the stats key must identify this document", expectedIds[i], ((StatsKeyObject) value).getId());
            assertEquals("the copy must carry the ordinary parameters too", "999", localParams.getAsString("root_folder_id"));
        }
    }

    /**
     * The stats key is no longer reachable from a crawl script.
     *
     * <p>
     * {@link BoxDataStore#createResultMap} copies the shared parameter map into the script scope,
     * so while the key was written there it was copied along with it, and under
     * {@code number_of_threads > 1} the instance a script found could have belonged to a
     * different document. Reaching it from real Groovy was only ever theoretical --
     * {@code "crawler.stats.key"} contains dots, so the name resolves as property navigation
     * rather than as a binding -- but {@code AbstractDataStore#convertValue} returns a value
     * verbatim when the template matches a resultMap key exactly, which needs no script syntax at
     * all. That is the path this asserts is now closed.
     * </p>
     */
    @Test
    public void test_storeItem_statsKeyNoLongerReachesTheScriptScope() {
        ComponentUtil.register(new SystemHelper(), "systemHelper");
        final CrawlerStatsHelper crawlerStatsHelper = new CrawlerStatsHelper();
        crawlerStatsHelper.init();
        ComponentUtil.register(crawlerStatsHelper, "crawlerStatsHelper");
        ComponentUtil.register(new FileTypeHelper(), "fileTypeHelper");

        // A stand-in for the Groovy engine that walks a dotted template as a path through the
        // result map, so a template convertValue does NOT short-circuit still resolves the way a
        // real engine would rather than throwing.
        final ScriptEngineFactory scriptEngineFactory = new ScriptEngineFactory();
        scriptEngineFactory.add("groovy", (template, resultMap) -> {
            Object value = resultMap;
            for (final String part : template.split("\\.")) {
                if (!(value instanceof Map)) {
                    return null;
                }
                value = ((Map<?, ?>) value).get(part);
            }
            return value;
        });
        ComponentUtil.register(scriptEngineFactory, "scriptEngineFactory");

        final RecordingBoxDataStore recordingStore = new RecordingBoxDataStore();
        final Set<String> crawledIds = ConcurrentHashMap.newKeySet();
        final ThrowingContentBoxClient client = new ThrowingContentBoxClient();
        final BoxAclResolver aclResolver = new BoxAclResolver(List.of(), null);
        final DataStoreParams paramMap = new DataStoreParams();
        final BoxDataStore.Config config = new BoxDataStore.Config(paramMap);

        final Map<String, String> scriptMap = new HashMap<>();
        scriptMap.put("stats_leak", Constants.CRAWLER_STATS_KEY);
        scriptMap.put("name", "file.name");

        final List<Map<String, Object>> stored = new ArrayList<>();
        final String infoJson = "{\"type\":\"file\",\"id\":\"file-1\",\"name\":\"test.txt\",\"size\":100,"
                + "\"has_collaborations\":false,\"path_collection\":{\"total_count\":0,\"entries\":[]}}";

        recordingStore.storeFile(new DataConfig(), new TestCallback() {
            @Override
            void test(final DataStoreParams p, final Map<String, Object> dataMap) {
                stored.add(dataMap);
            }
        }, config, paramMap, scriptMap, new HashMap<>(), client, aclResolver, crawledIds, new FakeBoxFile("file-1", infoJson));

        assertEquals("the document is still indexed", 1, stored.size());
        assertNull("internal crawl plumbing must not be indexable", stored.get(0).get("stats_leak"));
        // The engine stub really did run and really can reach into the result map, so the null
        // above is the key's absence rather than a script path that resolves nothing at all.
        assertEquals("an ordinary script template still resolves", "test.txt", stored.get(0).get("name"));
    }

    // --- matchesUrlFilter: the shared skip logic buildFileMap and buildFolderMap both use ---

    @Test
    public void test_matchesUrlFilter_nullFilter_alwaysMatches() {
        final TestableBoxDataStore testDataStore = new TestableBoxDataStore();

        assertTrue(testDataStore.callMatchesUrlFilter(null, "All Files/Projects/report.pdf"));
    }

    @Test
    public void test_matchesUrlFilter_filterMismatch_returnsFalse() {
        final TestableBoxDataStore testDataStore = new TestableBoxDataStore();
        final SimpleUrlFilter filter = new SimpleUrlFilter(false);

        assertFalse(testDataStore.callMatchesUrlFilter(filter, "All Files/Projects/report.pdf"));
    }

    @Test
    public void test_matchesUrlFilter_filterMatch_returnsTrue() {
        final TestableBoxDataStore testDataStore = new TestableBoxDataStore();
        final SimpleUrlFilter filter = new SimpleUrlFilter(true);

        assertTrue(testDataStore.callMatchesUrlFilter(filter, "All Files/Projects/report.pdf"));
    }

    // --- buildFolderMap: ignore_folder=false's per-folder document ---

    @Test
    public void test_buildFolderMap_urlUsesFolderShapeAndOmitsFileOnlyFields() {
        final TestableBoxDataStore testDataStore = new TestableBoxDataStore();
        // A real two-level path_collection (not empty): buildFolderMap must not choke on it, and
        // it is the same fixture test_getPath_folder_pathCollectionHoldsAncestorsOnly uses to pin
        // that path_collection holds ancestors only, never the folder itself.
        final String infoJson = "{\"type\":\"folder\",\"id\":\"folder-1\",\"name\":\"Projects\","
                + "\"path_collection\":{\"total_count\":1,\"entries\":[{\"id\":\"0\",\"name\":\"All Files\"}]}}";
        final FakeBoxFolder folder = new FakeBoxFolder("folder-1", infoJson);
        // Not a plain MockBoxClient: the base BoxClient.getFolderCollaborations() would build a
        // real, network-backed BoxFolder and fail noisily. This keeps the ACL side effect-free
        // since roles are not what this test is checking.
        final BoxClient client = new MockBoxClient() {
            @Override
            public Collection<BoxCollaboration.Info> getFolderCollaborations(final String folderId) {
                return List.of();
            }
        };
        final BoxAclResolver aclResolver = new BoxAclResolver(List.of(), null);
        final BoxDataStore.Config config = new BoxDataStore.Config(new DataStoreParams());
        final BoxDataStore.DocumentQuality quality = new BoxDataStore.DocumentQuality();

        final Map<String, Object> fileMap = testDataStore.callBuildFolderMap(config, client, aclResolver, new HashMap<>(), quality, folder);

        assertNotNull(fileMap);
        assertEquals("https://app.box.com/folder/folder-1", fileMap.get("url"));
        assertEquals("", fileMap.get("contents"));
        assertEquals("folder", fileMap.get("type"));
        assertEquals("folder-1", fileMap.get("id"));
        assertEquals("Projects", fileMap.get("name"));
        // A folder genuinely has no content, sha1 or download URL - these keys must be
        // absent, not merely null-valued by accident.
        assertFalse(fileMap.containsKey("sha1"));
        assertFalse(fileMap.containsKey("download_url"));
        // "size" is the exception: it must be there with no value, or file.size is Map.size()
        assertTrue(fileMap.containsKey("size"));
        assertNull(fileMap.get("size"));
        assertFalse(fileMap.containsKey("mimetype"));
        assertFalse(fileMap.containsKey("filetype"));
    }

    @Test
    public void test_getPath_folder_pathCollectionHoldsAncestorsOnly() {
        // Pins the shape include_pattern/exclude_pattern match a folder document against:
        // path_collection holds ancestors only, never the folder itself. If Box ever included the
        // folder in its own path_collection, getPath would emit "All Files/Projects/Projects"
        // instead of "All Files/Projects", and this test would catch it.
        final TestableBoxDataStore testDataStore = new TestableBoxDataStore();
        final String infoJson = "{\"type\":\"folder\",\"id\":\"folder-1\",\"name\":\"Projects\","
                + "\"path_collection\":{\"total_count\":1,\"entries\":[{\"id\":\"0\",\"name\":\"All Files\"}]}}";
        final FakeBoxFolder folder = new FakeBoxFolder("folder-1", infoJson);

        assertEquals("All Files/Projects", testDataStore.callGetPath(folder.getInfo()));
    }

    @Test
    public void test_defaultFolderFields_excludesFileOnlyNames() {
        // DEFAULT_FIELDS is file-shaped and carries names a folder object does not have; a
        // single-folder GET /folders/{id} must not be asked for them.
        final List<String> folderFields = Arrays.asList(BoxDataStore.DEFAULT_FOLDER_FIELDS);
        for (final String fileOnly : new String[] { "sha1", "file_version", "version_number", "comment_count", "lock", "extension",
                "is_package", "representations" }) {
            assertFalse(fileOnly + " is file-only and must not be requested for a folder", folderFields.contains(fileOnly));
        }
        // The three fields BoxAclResolver's folder role resolution needs must still be requested.
        for (final String needed : new String[] { "path_collection", "owned_by", "shared_link" }) {
            assertTrue(needed + " is required by BoxAclResolver and must still be requested for a folder", folderFields.contains(needed));
        }
    }

    @Test
    public void test_defaultFolderFields_omitsHasCollaborations() {
        // has_collaborations is a real folder field, but nothing reads it for a folder.
        // BoxFolder.Info#getHasCollaborations() returns a primitive boolean, so it could never
        // carry the "unknown" state BoxAclResolver.hasCollaborations is built on - that check is
        // on the file path, where BoxFile.Info returns a nullable Boolean - and a folder's own
        // collaborations are read unconditionally through the folder role cache.
        assertFalse("has_collaborations must not be requested for a folder: nothing reads it",
                Arrays.asList(BoxDataStore.DEFAULT_FOLDER_FIELDS).contains("has_collaborations"));
    }

    @Test
    public void test_buildFolderMap_requestsFolderFieldsNotConfigFields() {
        // config.fields defaults to (file-shaped) DEFAULT_FIELDS; buildFolderMap must not pass
        // that straight through to folder.getInfo(...).
        final TestableBoxDataStore testDataStore = new TestableBoxDataStore();
        final String infoJson = "{\"type\":\"folder\",\"id\":\"folder-1\",\"name\":\"Projects\","
                + "\"path_collection\":{\"total_count\":0,\"entries\":[]}}";
        final FakeBoxFolder folder = new FakeBoxFolder("folder-1", infoJson);
        final BoxClient client = new MockBoxClient() {
            @Override
            public Collection<BoxCollaboration.Info> getFolderCollaborations(final String folderId) {
                return List.of();
            }
        };
        final BoxAclResolver aclResolver = new BoxAclResolver(List.of(), null);
        final BoxDataStore.Config config = new BoxDataStore.Config(new DataStoreParams());
        final BoxDataStore.DocumentQuality quality = new BoxDataStore.DocumentQuality();

        testDataStore.callBuildFolderMap(config, client, aclResolver, new HashMap<>(), quality, folder);

        assertEquals(Arrays.asList(BoxDataStore.DEFAULT_FOLDER_FIELDS), Arrays.asList(folder.lastRequestedFields));
    }

    @Test
    public void test_buildFolderMap_rolesGoThroughAclResolverFolderOverload() {
        // Proves storeFolder gives folders the same role treatment as files: default_permissions,
        // the defaultDataMap role merge, and BoxAclResolver's folder-specific ACL resolution.
        final TestableBoxDataStore testDataStore = new TestableBoxDataStore();
        final String infoJson = "{\"type\":\"folder\",\"id\":\"folder-1\",\"name\":\"Projects\","
                + "\"path_collection\":{\"total_count\":0,\"entries\":[]}}";
        final FakeBoxFolder folder = new FakeBoxFolder("folder-1", infoJson);
        final BoxClient client = new MockBoxClient() {
            @Override
            public Collection<BoxCollaboration.Info> getFolderCollaborations(final String folderId) {
                return List.of();
            }
        };
        // default_permissions is set directly on the resolver rather than through paramMap: the
        // Config path (Config.getDefaultPermissions) needs a PermissionHelper component that
        // this narrow test classpath does not provide. What is under test here is that
        // buildFolderMap passes whatever the resolver was built with through to the folder's
        // roles, exactly as it does for files - not Config's own already-file-proven wiring.
        final BoxDataStore.Config config = new BoxDataStore.Config(new DataStoreParams());
        final BoxAclResolver aclResolver = new BoxAclResolver(List.of("Rfolder-default-role"), null);
        final Map<String, Object> defaultDataMap = new HashMap<>();
        defaultDataMap.put(ComponentUtil.getFessConfig().getIndexFieldRole(), List.of("Rfrom-default-data-map"));
        final BoxDataStore.DocumentQuality quality = new BoxDataStore.DocumentQuality();

        final Map<String, Object> fileMap = testDataStore.callBuildFolderMap(config, client, aclResolver, defaultDataMap, quality, folder);

        @SuppressWarnings("unchecked")
        final List<String> roles = (List<String>) fileMap.get("roles");
        assertTrue("default_permissions must reach the folder document", roles.contains("Rfolder-default-role"));
        assertTrue("the defaultDataMap role merge must reach the folder document", roles.contains("Rfrom-default-data-map"));
    }

    @Test
    public void test_storeFolder_swallowedAclFailure_indexesDegradedDocumentAndReleasesClaim() {
        // Mirrors test_storeFile_swallowedContentFailure_indexesDegradedDocumentAndReleasesClaim:
        // proves storeFolder shares storeItem's claim/degradation wiring with storeFile, not a
        // reimplementation of it.
        ComponentUtil.register(new SystemHelper(), "systemHelper");
        final CrawlerStatsHelper crawlerStatsHelper = new CrawlerStatsHelper();
        crawlerStatsHelper.init();
        ComponentUtil.register(crawlerStatsHelper, "crawlerStatsHelper");

        final RecordingBoxDataStore recordingStore = new RecordingBoxDataStore();
        final Set<String> crawledIds = ConcurrentHashMap.newKeySet();
        final String folderKey = BoxDataStore.itemKey(BoxClient.ITEM_TYPE_FOLDER, "folder-1");
        recordingStore.markCrawled(crawledIds, folderKey);

        final String infoJson = "{\"type\":\"folder\",\"id\":\"folder-1\",\"name\":\"Projects\","
                + "\"path_collection\":{\"total_count\":0,\"entries\":[]}}";
        final FakeBoxFolder folder = new FakeBoxFolder("folder-1", infoJson);
        // A client whose folder collaboration lookup always fails, driving BoxAclResolver's
        // swallowed-failure path (quality.aclDegraded = true) for the folder's own roles.
        final BoxClient client = new MockBoxClient() {
            @Override
            public Collection<BoxCollaboration.Info> getFolderCollaborations(final String folderId) {
                throw new RuntimeException("simulated folder collaboration lookup failure");
            }
        };
        final BoxAclResolver aclResolver = new BoxAclResolver(List.of(), null);
        final DataConfig dataConfig = new DataConfig();
        final DataStoreParams paramMap = new DataStoreParams();
        final BoxDataStore.Config config = new BoxDataStore.Config(paramMap);
        final Map<String, String> scriptMap = new HashMap<>();
        final Map<String, Object> defaultDataMap = new HashMap<>();
        final List<Map<String, Object>> stored = new ArrayList<>();
        final IndexUpdateCallback callback = new TestCallback() {
            @Override
            void test(final DataStoreParams p, final Map<String, Object> dataMap) {
                stored.add(dataMap);
            }
        };

        recordingStore.storeFolder(dataConfig, callback, config, paramMap, scriptMap, defaultDataMap, client, aclResolver, crawledIds,
                folder);

        assertEquals("a degraded folder document must still be indexed, not dropped", 1, stored.size());
        assertFalse("a degraded outcome must release the claim so a later collaborator can retry", crawledIds.contains(folderKey));
        assertEquals("releaseCrawled must be called for the degraded folder", List.of(folderKey), recordingStore.releasedIds);
    }

    @Test
    public void test_storeItem_logsTheItemOfAFailureAndNoneOfItsValues() {
        ComponentUtil.register(new SystemHelper(), "systemHelper");
        final CrawlerStatsHelper crawlerStatsHelper = new CrawlerStatsHelper();
        crawlerStatsHelper.init();
        ComponentUtil.register(crawlerStatsHelper, "crawlerStatsHelper");
        ComponentUtil.register(new FailureUrlService() {
            @Override
            public FailureUrl store(final CrawlingConfig crawlingConfig, final String errorName, final String url, final Throwable e) {
                return null;
            }
        }, FailureUrlService.class.getCanonicalName());

        for (final RuntimeException failure : List.of(new IllegalStateException("rejected"),
                new CrawlingAccessException("not accessible"))) {
            final IndexUpdateCallback callback = new TestCallback() {
                @Override
                void test(final DataStoreParams p, final Map<String, Object> dataMap) {
                    assertEquals("SECRET-MARKER", dataMap.get("content"));
                    throw failure;
                }
            };
            final List<String> warnings = new ArrayList<>();
            final BoxClientTest.CapturingAppender appender = BoxClientTest.CapturingAppender.attachTo(BoxDataStore.class, warnings);
            try {
                dataStore.storeItem(new DataConfig(), callback, new BoxDataStore.Config(new DataStoreParams()), new DataStoreParams(),
                        new HashMap<>(), Map.of("content", "SECRET-MARKER"), ConcurrentHashMap.newKeySet(), "12345",
                        BoxDataStore.itemKey(BoxClient.ITEM_TYPE_FILE, "12345"), (helper, statsKey, quality) -> new HashMap<>());
            } finally {
                appender.detach();
            }

            assertEquals(List.of("Crawling Access Exception at : file:12345"), warnings);
        }
    }

    // --- crawlFolder: the wiring shared by crawlUserFolders (per user) and crawlRootFolder ---

    @Test
    public void test_crawlFolder_ignoreFolderTrue_passesNullFolderConsumer() {
        final RecordingGetFilesBoxClient client = new RecordingGetFilesBoxClient();
        final DataStoreParams paramMap = new DataStoreParams();
        final BoxDataStore.Config config = new BoxDataStore.Config(paramMap); // ignoreFolder defaults true
        final BoxAclResolver aclResolver = new BoxAclResolver(List.of(), null);
        final ExecutorService executorService = Executors.newSingleThreadExecutor();
        try {
            dataStore.crawlFolder(new DataConfig(), new TestCallback() {
                @Override
                void test(final DataStoreParams p, final Map<String, Object> dataMap) {
                }
            }, config, paramMap, new HashMap<>(), new HashMap<>(), client, new FakeBoxFolder("root", "{}"), aclResolver,
                    ConcurrentHashMap.newKeySet(), executorService, 0L);
        } finally {
            executorService.shutdownNow();
        }

        assertNotNull(client.capturedFileConsumer);
        assertNull("ignore_folder defaults to true: a caller who does not want folders must not receive a folder consumer",
                client.capturedFolderConsumer);
    }

    @Test
    public void test_crawlFolder_listingRequestsMinimalFieldsNotConfigFields() {
        // The listing's results are discarded - every entry becomes a bare BoxFile/BoxFolder by
        // id and both consumers re-fetch - so anything beyond type/id/name inflates every
        // GET /folders/{id}/items response for nothing. Worse, getFiles retries only 401, so a
        // 400 from a name that endpoint rejects would propagate out of storeData and abort the
        // whole crawl on the default configuration.
        final RecordingGetFilesBoxClient client = new RecordingGetFilesBoxClient();
        final DataStoreParams paramMap = new DataStoreParams();
        final BoxDataStore.Config config = new BoxDataStore.Config(paramMap);
        final BoxAclResolver aclResolver = new BoxAclResolver(List.of(), null);
        final ExecutorService executorService = Executors.newSingleThreadExecutor();
        try {
            dataStore.crawlFolder(new DataConfig(), new TestCallback() {
                @Override
                void test(final DataStoreParams p, final Map<String, Object> dataMap) {
                }
            }, config, paramMap, new HashMap<>(), new HashMap<>(), client, new FakeBoxFolder("root", "{}"), aclResolver,
                    ConcurrentHashMap.newKeySet(), executorService, 0L);
        } finally {
            executorService.shutdownNow();
        }

        assertEquals("the folder listing must request only the names the traversal reads", Arrays.asList(BoxDataStore.LISTING_FIELDS),
                Arrays.asList(client.capturedFields));
        // config.fields defaults to the 33-name file list; not one of its file-shaped extras may
        // reach the items endpoint.
        for (final String fileOnly : new String[] { "path_collection", "sha1", "file_version", "has_collaborations" }) {
            assertFalse(fileOnly + " must not be sent to the folder-listing endpoint",
                    Arrays.asList(client.capturedFields).contains(fileOnly));
        }
    }

    @Test
    public void test_crawlFolder_ignoreFolderFalse_passesNonNullFolderConsumer() {
        final RecordingGetFilesBoxClient client = new RecordingGetFilesBoxClient();
        final DataStoreParams paramMap = new DataStoreParams();
        paramMap.put("ignore_folder", "false");
        final BoxDataStore.Config config = new BoxDataStore.Config(paramMap);
        final BoxAclResolver aclResolver = new BoxAclResolver(List.of(), null);
        final ExecutorService executorService = Executors.newSingleThreadExecutor();
        try {
            dataStore.crawlFolder(new DataConfig(), new TestCallback() {
                @Override
                void test(final DataStoreParams p, final Map<String, Object> dataMap) {
                }
            }, config, paramMap, new HashMap<>(), new HashMap<>(), client, new FakeBoxFolder("root", "{}"), aclResolver,
                    ConcurrentHashMap.newKeySet(), executorService, 0L);
        } finally {
            executorService.shutdownNow();
        }

        assertNotNull(client.capturedFolderConsumer);
    }

    @Test
    public void test_crawlFolder_fileAndFolderSharingNumericId_bothProcessed() throws InterruptedException {
        // Box does not document that file ids and folder ids are drawn from disjoint spaces -
        // getUrl and BoxAclResolver's javadoc both treat "unique id" as scoped to one item type,
        // never across types. If a file and a folder happened to share a numeric id, the shared
        // crawledIds set must not let one silently drop the other.
        final RecordingGetFilesBoxClient client = new RecordingGetFilesBoxClient();
        final DataStoreParams paramMap = new DataStoreParams();
        paramMap.put("ignore_folder", "false");
        final BoxDataStore.Config config = new BoxDataStore.Config(paramMap);
        final BoxAclResolver aclResolver = new BoxAclResolver(List.of(), null);
        final Set<String> crawledIds = ConcurrentHashMap.newKeySet();
        final ExecutorService executorService = Executors.newSingleThreadExecutor();
        final RecordingStoreBoxDataStore store = new RecordingStoreBoxDataStore();

        try {
            store.crawlFolder(new DataConfig(), new TestCallback() {
                @Override
                void test(final DataStoreParams p, final Map<String, Object> dataMap) {
                }
            }, config, paramMap, new HashMap<>(), new HashMap<>(), client, new FakeBoxFolder("root", "{}"), aclResolver, crawledIds,
                    executorService, 0L);

            client.capturedFileConsumer.accept(new FakeBoxFile("42", "{\"type\":\"file\",\"id\":\"42\"}"));
            client.capturedFolderConsumer.accept(new FakeBoxFolder("42", "{}"));
        } finally {
            executorService.shutdown();
            assertTrue(executorService.awaitTermination(5, TimeUnit.SECONDS));
        }

        assertEquals("the file with id 42 must be processed", List.of("42"), store.storedFileIds);
        assertEquals("the folder with id 42 must ALSO be processed, not silently dropped by a colliding dedup key", List.of("42"),
                store.storedFolderIds);
    }

    @Test
    public void test_crawlFolder_folderConsumerBody_claimsQueuesThrottlesAndRespectsAlive() throws InterruptedException {
        // Exercises the folder consumer's own body - the alive check, the markCrawled claim, the
        // executor hand-off and the read_interval throttle. No other test invokes
        // capturedFolderConsumer.accept(...): it was previously only ever asserted null/non-null.
        final RecordingGetFilesBoxClient client = new RecordingGetFilesBoxClient();
        final DataStoreParams paramMap = new DataStoreParams();
        paramMap.put("ignore_folder", "false");
        final BoxDataStore.Config config = new BoxDataStore.Config(paramMap);
        final BoxAclResolver aclResolver = new BoxAclResolver(List.of(), null);
        final Set<String> crawledIds = ConcurrentHashMap.newKeySet();
        final ExecutorService executorService = Executors.newSingleThreadExecutor();
        final RecordingStoreBoxDataStore store = new RecordingStoreBoxDataStore();

        try {
            store.crawlFolder(new DataConfig(), new TestCallback() {
                @Override
                void test(final DataStoreParams p, final Map<String, Object> dataMap) {
                }
            }, config, paramMap, new HashMap<>(), new HashMap<>(), client, new FakeBoxFolder("root", "{}"), aclResolver, crawledIds,
                    executorService, 5L /* readInterval > 0, so the throttle actually runs */);

            // Phase 1: alive=false must stop the folder from ever reaching the executor.
            store.setAliveForTest(false);
            client.capturedFolderConsumer.accept(new FakeBoxFolder("blocked-by-alive", "{}"));

            // Phase 2: alive=true. The first accept() must claim, queue and throttle; the
            // duplicate second accept() of the same id must be blocked by markCrawled.
            store.setAliveForTest(true);
            client.capturedFolderConsumer.accept(new FakeBoxFolder("folder-1", "{}"));
            client.capturedFolderConsumer.accept(new FakeBoxFolder("folder-1", "{}"));
        } finally {
            executorService.shutdown();
            assertTrue(executorService.awaitTermination(5, TimeUnit.SECONDS));
        }

        assertEquals("alive=false must block the first folder, and the duplicate second folder-1 must be blocked by markCrawled - "
                + "only one storeFolder call may reach the executor", List.of("folder-1"), store.storedFolderIds);
        assertEquals("the read_interval throttle must run exactly once, for the single accepted folder", 1, store.sleepCalls.get());
    }

    // --- crawlUserFolders: the per-user identity hand-off ---

    @Test
    public void test_crawlUserFolders_everyUserIsCrawledWithItsOwnClientNotTheSharedOne() {
        // The central claim of the executor redesign: asUser() is never called on a shared
        // connection again. Every user's walk must run through the client forUser() handed out
        // for that user, walking that client's own root folder - never through the
        // service-account client crawlUserFolders was given.
        final TwoUserBoxClient client = new TwoUserBoxClient();
        final UserCrawlRecordingBoxDataStore store = new UserCrawlRecordingBoxDataStore();
        final DataStoreParams paramMap = new DataStoreParams();
        final BoxDataStore.Config config = new BoxDataStore.Config(paramMap);

        store.crawlUserFolders(new DataConfig(), new TestCallback() {
            @Override
            void test(final DataStoreParams p, final Map<String, Object> dataMap) {
            }
        }, config, paramMap, new HashMap<>(), new HashMap<>(), client);

        assertEquals("every enumerated user must be impersonated", List.of("u1", "u2"), client.forUserCalls);
        assertEquals("every user must reach crawlFolder", 2, store.crawlClients.size());
        assertSame("user u1 must be crawled with its own client", client.userClients.get("u1"), store.crawlClients.get(0));
        assertSame("user u2 must be crawled with its own client", client.userClients.get("u2"), store.crawlClients.get(1));
        assertNotSame("the shared service-account client must never crawl a user's folders", client, store.crawlClients.get(0));
        assertNotSame("the shared service-account client must never crawl a user's folders", client, store.crawlClients.get(1));
        assertEquals("each user's walk must start from that user's own root folder", List.of("root-u1", "root-u2"), store.crawlFolderIds);
    }

    @Test
    public void test_crawlUserFolders_aliveFalse_skipsEveryUserWithoutImpersonating() {
        // The alive check guards the consumer body, so a stop request must prevent even the
        // forUser() token work, not just the crawl.
        final TwoUserBoxClient client = new TwoUserBoxClient();
        final UserCrawlRecordingBoxDataStore store = new UserCrawlRecordingBoxDataStore();
        store.setAliveForTest(false);
        final DataStoreParams paramMap = new DataStoreParams();
        final BoxDataStore.Config config = new BoxDataStore.Config(paramMap);

        store.crawlUserFolders(new DataConfig(), new TestCallback() {
            @Override
            void test(final DataStoreParams p, final Map<String, Object> dataMap) {
            }
        }, config, paramMap, new HashMap<>(), new HashMap<>(), client);

        assertEquals("a stop request must skip impersonation entirely", List.of(), client.forUserCalls);
        assertEquals("a stop request must skip every user's crawl", List.of(), store.crawlFolderIds);
    }

    // --- crawlUserFolders: one failing user must not cost the others ---

    @Test
    public void test_storeData_userAuthenticationFails_othersAreIndexedAndTheCrawlFails() {
        assertOneFailingUserIsSkipped(new FailingUserBoxClient("u2", null));
    }

    @Test
    public void test_storeData_userFolderListingFails_othersAreIndexedAndTheCrawlFails() {
        assertOneFailingUserIsSkipped(new FailingUserBoxClient(null, "u2"));
    }

    @Test
    public void test_storeData_interruptedWhileCrawlingAUser_stopsInsteadOfGoingOn() {
        final FailingUserBoxClient client = new FailingUserBoxClient("u2", null) {
            @Override
            RuntimeException failure() {
                return new InterruptedRuntimeException(new InterruptedException());
            }
        };

        assertThrows(InterruptedRuntimeException.class,
                () -> new DispatchTestBoxDataStore(client).storeData(new DataConfig(), new TestCallback() {
                    @Override
                    void test(final DataStoreParams p, final Map<String, Object> dataMap) {
                    }
                }, new DataStoreParams(), new HashMap<>(), new HashMap<>()));
        assertEquals("u3 must not be impersonated after an interrupt", List.of("u1", "u2"), client.forUserCalls);
    }

    /** Crawls three users of which u2 fails. */
    private void assertOneFailingUserIsSkipped(final FailingUserBoxClient client) {
        ComponentUtil.register(new SystemHelper(), "systemHelper");
        final CrawlerStatsHelper crawlerStatsHelper = new CrawlerStatsHelper();
        crawlerStatsHelper.init();
        ComponentUtil.register(crawlerStatsHelper, "crawlerStatsHelper");
        ComponentUtil.register(new FileTypeHelper(), "fileTypeHelper");
        final List<String> failureUrls = new ArrayList<>();
        ComponentUtil.register(new FailureUrlService() {
            @Override
            public FailureUrl store(final CrawlingConfig crawlingConfig, final String errorName, final String url, final Throwable e) {
                failureUrls.add(url);
                return null;
            }
        }, FailureUrlService.class.getCanonicalName());

        final List<Object> indexed = new ArrayList<>();
        final BoxDataStore store = new DispatchTestBoxDataStore(client) {
            @Override
            protected String getFileMimeType(final BoxFile.Info info) {
                return "text/plain";
            }

            @Override
            protected String getFileContents(final BoxClient boxClient, final BoxFile file, final BoxFile.Info info,
                    final String downloadURL, final String mimeType, final boolean ignoreError, final DocumentQuality quality) {
                return "text";
            }
        };

        final DataStoreException e = assertThrows(DataStoreException.class, () -> store.storeData(new DataConfig(), new TestCallback() {
            @Override
            void test(final DataStoreParams p, final Map<String, Object> dataMap) {
                indexed.add(((Map<?, ?>) dataMap.get("title")).get("name"));
            }
        }, new DataStoreParams(), Map.of("title", "file"), new HashMap<>()));

        assertTrue(e.getMessage(), e.getMessage().contains("1 user(s)"));
        assertEquals("the users before and after the failing one must be indexed", List.of("u1.txt", "u3.txt"), indexed);
        assertEquals(List.of("Box:user:u2"), failureUrls);
    }

    // --- storeData: a file which cannot be read ---

    @Test
    public void test_storeData_fileWhichCannotBeReadForNow_isRecordedAndTheCrawlFails() {
        for (final int status : new int[] { 500, 429, 401 }) {
            final List<String> failureUrls = new ArrayList<>();
            final DataStoreException e = assertThrows(DataStoreException.class, () -> crawlOneUnreadableFile(status, failureUrls));

            assertTrue(e.getMessage(), e.getMessage().contains("incomplete"));
            assertEquals(List.of("Box:file:file-u1"), failureUrls);
        }
    }

    /** A file which Box refuses is left out, as one which was deleted. */
    @Test
    public void test_storeData_refusedFile_isRecordedAndTheCrawlSucceeds() {
        for (final int status : new int[] { 403, 404 }) {
            final List<String> failureUrls = new ArrayList<>();

            crawlOneUnreadableFile(status, failureUrls);

            assertEquals(List.of("Box:file:file-u1"), failureUrls);
        }
    }

    /** Crawls one folder whose only file is answered with the given status. */
    private void crawlOneUnreadableFile(final int status, final List<String> failureUrls) {
        ComponentUtil.register(new SystemHelper(), "systemHelper");
        final CrawlerStatsHelper crawlerStatsHelper = new CrawlerStatsHelper();
        crawlerStatsHelper.init();
        ComponentUtil.register(crawlerStatsHelper, "crawlerStatsHelper");
        ComponentUtil.register(new FailureUrlService() {
            @Override
            public FailureUrl store(final CrawlingConfig crawlingConfig, final String errorName, final String url, final Throwable e) {
                failureUrls.add(url);
                return null;
            }
        }, FailureUrlService.class.getCanonicalName());
        final BoxClient client = new UserRootBoxClient("u1") {
            @Override
            public BoxFolder getFolder(final String folderId) {
                return new BoxFolder(null, folderId);
            }

            @Override
            public void getFiles(final BoxFolder folder, final String[] fields, final Consumer<BoxFile> fileConsumer,
                    final Consumer<BoxFolder> folderConsumer) {
                fileConsumer.accept(new BoxFile(null, "file-u1") {
                    @Override
                    public BoxFile.Info getInfo(final String... infoFields) {
                        throw new BoxAPIError("simulated failure",
                                new RequestInfo("GET", "https://api.box.com/2.0/files/1", Map.of(), Map.of()),
                                new ResponseInfo(status, Map.of()));
                    }
                });
            }
        };
        final DataStoreParams paramMap = new DataStoreParams();
        paramMap.put("root_folder_id", "100");

        new DispatchTestBoxDataStore(client).storeData(new DataConfig(), new TestCallback() {
            @Override
            void test(final DataStoreParams p, final Map<String, Object> dataMap) {
                fail("nothing can be indexed");
            }
        }, paramMap, new HashMap<>(), new HashMap<>());
    }

    /** A broken file stays broken, so it must not fail every crawl. */
    @Test
    public void test_storeFile_brokenContent_isRecordedAndDoesNotMarkTheCrawlIncomplete() {
        ComponentUtil.register(new ExtractorFactory() {
            @Override
            public ExtractorBuilder builder(final InputStream in, final Map<String, String> params) {
                return new ExtractorBuilder(null, in, params) {
                    @Override
                    public ExtractData extract() {
                        throw new ExtractException("Failed to extract data.", new IOException("broken file"));
                    }
                };
            }
        }, "extractorFactory");
        for (final String name : new String[] { "broken.txt", "broken.boxnote" }) {
            final List<String> failureUrls = new ArrayList<>();
            final BoxDataStore.Config config = storeUnreadableContent(name, in -> in, failureUrls);

            assertEquals(List.of("Box:file:1"), failureUrls);
            assertFalse(name, config.incomplete.get());
        }
    }

    /** The complement: a download which may succeed later does mark it. */
    @Test
    public void test_storeFile_downloadWhichMaySucceedLater_marksTheCrawlIncomplete() {
        final List<String> failureUrls = new ArrayList<>();
        final BoxDataStore.Config config = storeUnreadableContent("broken.txt", in -> {
            throw new CrawlingAccessException("download", new IOException("reset"));
        }, failureUrls);

        assertEquals(List.of("Box:file:1"), failureUrls);
        assertTrue(config.incomplete.get());
    }

    /** The download URL is a request to Box, which a skipped file must not need. */
    @Test
    public void test_storeFile_skippedFile_doesNotRequestTheDownloadUrl() {
        final List<String> failureUrls = new ArrayList<>();
        final DataStoreParams paramMap = new DataStoreParams();
        paramMap.put("max_size", "0");
        final BoxDataStore.Config config =
                storeFile(new MockBoxClient(), new FakeBoxFile("1", "{\"type\":\"file\",\"id\":\"1\",\"name\":\"a.txt\",\"size\":1}") {
                    @Override
                    public URL getDownloadURL() {
                        throw new CrawlingAccessException("must not be requested");
                    }
                }, paramMap, failureUrls);

        assertEquals(List.of(), failureUrls);
        assertFalse(config.incomplete.get());
    }

    /** A skipped item was not seen, so Fess must not take its documents as removed. */
    @Test
    public void test_storeData_itemSkippedByTheListing_theCrawlFails() {
        final BoxClient client = new UserRootBoxClient("u1") {
            @Override
            public BoxFolder getFolder(final String folderId) {
                return new BoxFolder(null, folderId);
            }

            @Override
            public void getFiles(final BoxFolder folder, final String[] fields, final Consumer<BoxFile> fileConsumer,
                    final Consumer<BoxFolder> folderConsumer) {
                // nothing is listed
            }

            @Override
            public boolean hasSkippedItems() {
                return true;
            }
        };
        final DataStoreParams paramMap = new DataStoreParams();
        paramMap.put("root_folder_id", "100");

        final DataStoreException e = assertThrows(DataStoreException.class,
                () -> new DispatchTestBoxDataStore(client).storeData(new DataConfig(), new TestCallback() {
                    @Override
                    void test(final DataStoreParams p, final Map<String, Object> dataMap) {
                    }
                }, paramMap, new HashMap<>(), new HashMap<>()));

        assertTrue(e.getMessage(), e.getMessage().contains("incomplete"));
    }

    /** Stores a file whose downloaded bytes are not readable, with both ignore settings off. */
    private BoxDataStore.Config storeUnreadableContent(final String name, final UnaryOperator<InputStream> download,
            final List<String> failureUrls) {
        ComponentUtil.setFessConfig(new FessConfig.SimpleImpl() {
            private static final long serialVersionUID = 1L;

            @Override
            public boolean isCrawlerIgnoreContentException() {
                return false;
            }
        });
        final DataStoreParams paramMap = new DataStoreParams();
        paramMap.put("ignore_error", "false");
        final BoxClient client = new MockBoxClient() {
            @Override
            public InputStream getFileInputStream(final BoxFile file) {
                return download.apply(new ByteArrayInputStream("not a box note".getBytes(StandardCharsets.UTF_8)));
            }
        };
        return storeFile(client, new FakeBoxFile("1", "{\"type\":\"file\",\"id\":\"1\",\"name\":\"" + name + "\",\"size\":1}"), paramMap,
                failureUrls);
    }

    private BoxDataStore.Config storeFile(final BoxClient client, final BoxFile file, final DataStoreParams paramMap,
            final List<String> failureUrls) {
        ComponentUtil.register(new SystemHelper(), "systemHelper");
        final CrawlerStatsHelper crawlerStatsHelper = new CrawlerStatsHelper();
        crawlerStatsHelper.init();
        ComponentUtil.register(crawlerStatsHelper, "crawlerStatsHelper");
        ComponentUtil.register(new FileTypeHelper(), "fileTypeHelper");
        ComponentUtil.register(new FailureUrlService() {
            @Override
            public FailureUrl store(final CrawlingConfig crawlingConfig, final String errorName, final String url, final Throwable e) {
                failureUrls.add(url);
                return null;
            }
        }, FailureUrlService.class.getCanonicalName());

        final BoxDataStore.Config config = new BoxDataStore.Config(paramMap);
        new RecordingBoxDataStore().storeFile(new DataConfig(), new TestCallback() {
            @Override
            void test(final DataStoreParams p, final Map<String, Object> dataMap) {
                fail("nothing can be indexed");
            }
        }, config, paramMap, new HashMap<>(), new HashMap<>(), client, new BoxAclResolver(List.of(), null), new HashSet<>(), file);
        return config;
    }

    /** Empty content must not replace the indexed one when the download may succeed later. */
    @Test
    public void test_getFileContents_downloadWhichMaySucceedLater_isNotIgnored() {
        final BoxFile file = new BoxFile(null, "file-1");
        final BoxFile.Info info = file.new Info("{\"name\":\"test.txt\"}");
        final BoxClient client = new ThrowingContentBoxClient() {
            @Override
            public InputStream getFileInputStream(final BoxFile boxFile) {
                throw new CrawlingAccessException("download", new BoxAPIError("simulated failure",
                        new RequestInfo("GET", "https://dl.boxcloud.com/d/1", Map.of(), Map.of()), new ResponseInfo(500, Map.of())));
            }
        };

        assertThrows(DataStoreCrawlingException.class, () -> dataStore.getFileContents(client, file, info,
                "https://app.box.com/download/file-1", "text/plain", true, new BoxDataStore.DocumentQuality()));
    }

    // --- storeData: the workers must finish for the crawl to succeed ---

    @Test
    public void test_storeData_userCrawlNotFinishedInTime_theCrawlFails() {
        assertTimedOutCrawlFails(new TwoUserBoxClient(), new DataStoreParams());
    }

    @Test
    public void test_storeData_rootFolderCrawlNotFinishedInTime_theCrawlFails() {
        final DataStoreParams paramMap = new DataStoreParams();
        paramMap.put("root_folder_id", "100");
        assertTimedOutCrawlFails(new RecordingGetFilesBoxClient(), paramMap);
    }

    @Test
    public void test_storeData_notFinishedInTime_doesNotMaskAnEarlierFailure() {
        final IllegalStateException failure = new IllegalStateException("listing failed");
        final MockBoxClient client = new MockBoxClient() {
            @Override
            public void getUsers(final String filterTerm, final Consumer<BoxUser.Info> consumer) {
                throw failure;
            }
        };

        final IllegalStateException e = assertThrows(IllegalStateException.class,
                () -> new TimedOutBoxDataStore(client).storeData(new DataConfig(), new TestCallback() {
                    @Override
                    void test(final DataStoreParams p, final Map<String, Object> dataMap) {
                    }
                }, new DataStoreParams(), new HashMap<>(), new HashMap<>()));

        assertSame(failure, e);
    }

    private void assertTimedOutCrawlFails(final BoxClient client, final DataStoreParams paramMap) {
        final DataStoreException e = assertThrows(DataStoreException.class,
                () -> new TimedOutBoxDataStore(client).storeData(new DataConfig(), new TestCallback() {
                    @Override
                    void test(final DataStoreParams p, final Map<String, Object> dataMap) {
                    }
                }, paramMap, new HashMap<>(), new HashMap<>()));

        assertTrue(e.getMessage(), e.getMessage().contains("did not finish"));
    }

    /** A BoxDataStore that walks no folder and whose workers never finish in time. */
    static class TimedOutBoxDataStore extends DispatchTestBoxDataStore {
        TimedOutBoxDataStore(final BoxClient client) {
            super(client);
        }

        @Override
        protected ExecutorService newFixedThreadPool(final int nThreads) {
            return new ThreadPoolExecutor(nThreads, nThreads, 0L, TimeUnit.MILLISECONDS, new LinkedBlockingQueue<>(nThreads),
                    new ThreadPoolExecutor.CallerRunsPolicy()) {
                @Override
                public boolean awaitTermination(final long timeout, final TimeUnit unit) {
                    return false;
                }
            };
        }

        @Override
        protected void crawlFolder(final DataConfig dataConfig, final IndexUpdateCallback callback, final Config config,
                final DataStoreParams paramMap, final Map<String, String> scriptMap, final Map<String, Object> defaultDataMap,
                final BoxClient client, final BoxFolder rootFolder, final BoxAclResolver aclResolver, final Set<String> crawledIds,
                final ExecutorService executorService, final long readInterval) {
            // no items
        }
    }

    // --- crawlRootFolder / storeData: the root_folder_id dispatch ---

    @Test
    public void test_crawlRootFolder_resolvesFolderByIdAndSharesCrawlFolderWiring() {
        final RecordingGetFilesBoxClient client = new RecordingGetFilesBoxClient();
        final ExecutorCapturingBoxDataStore store = new ExecutorCapturingBoxDataStore();
        final DataStoreParams paramMap = new DataStoreParams();
        final BoxDataStore.Config config = new BoxDataStore.Config(paramMap);
        final DataConfig dataConfig = new DataConfig();
        final Map<String, String> scriptMap = new HashMap<>();
        final Map<String, Object> defaultDataMap = new HashMap<>();
        final IndexUpdateCallback callback = new TestCallback() {
            @Override
            void test(final DataStoreParams p, final Map<String, Object> dataMap) {
            }
        };

        store.crawlRootFolder(dataConfig, callback, config, paramMap, scriptMap, defaultDataMap, client, "999");

        assertEquals("999", client.capturedFolder.getID());
        assertNotNull(client.capturedFileConsumer);
        assertNull(client.capturedFolderConsumer);
        assertFalse("root_folder_id must not enumerate users", client.getUsersCalled);
        assertNotNull(store.lastExecutorService);
        assertTrue("the executor crawlFolder was given must have been shut down", store.lastExecutorService.isShutdown());
    }

    @Test
    public void test_storeData_rootFolderIdSet_crawlsSingleFolderNotUsers() {
        final RecordingGetFilesBoxClient client = new RecordingGetFilesBoxClient();
        final DispatchTestBoxDataStore store = new DispatchTestBoxDataStore(client);
        final DataStoreParams paramMap = new DataStoreParams();
        paramMap.put("root_folder_id", "999");

        store.storeData(new DataConfig(), new TestCallback() {
            @Override
            void test(final DataStoreParams p, final Map<String, Object> dataMap) {
            }
        }, paramMap, new HashMap<>(), new HashMap<>());

        assertEquals("999", client.capturedFolder.getID());
        assertFalse("root_folder_id set must not enumerate users", client.getUsersCalled);
    }

    @Test
    public void test_storeData_rootFolderIdUnset_crawlsUsersNotSingleFolder() {
        final RecordingGetFilesBoxClient client = new RecordingGetFilesBoxClient();
        final DispatchTestBoxDataStore store = new DispatchTestBoxDataStore(client);
        final DataStoreParams paramMap = new DataStoreParams();

        store.storeData(new DataConfig(), new TestCallback() {
            @Override
            void test(final DataStoreParams p, final Map<String, Object> dataMap) {
            }
        }, paramMap, new HashMap<>(), new HashMap<>());

        assertTrue("an unset root_folder_id must keep enumerating every user, as before", client.getUsersCalled);
        assertNull("crawlUserFolders never calls the recording client's own getFiles override directly", client.capturedFolder);
    }

    @Test
    public void test_storeData_rootFolderIdBlank_crawlsUsersNotSingleFolder() {
        final RecordingGetFilesBoxClient client = new RecordingGetFilesBoxClient();
        final DispatchTestBoxDataStore store = new DispatchTestBoxDataStore(client);
        final DataStoreParams paramMap = new DataStoreParams();
        paramMap.put("root_folder_id", "   ");

        store.storeData(new DataConfig(), new TestCallback() {
            @Override
            void test(final DataStoreParams p, final Map<String, Object> dataMap) {
            }
        }, paramMap, new HashMap<>(), new HashMap<>());

        assertTrue("a blank root_folder_id must behave exactly as unset", client.getUsersCalled);
    }

    @Test
    public void test_storeData_rootFolderIdWithSurroundingWhitespace_isTrimmedBeforeLookup() {
        // The blank test above ("   ") already passes even without trim(), since
        // StringUtil.isNotBlank rejects it either way. What trim() actually protects is a
        // non-blank value with stray whitespace reaching client.getFolder(" 999 ") untrimmed.
        final RecordingGetFilesBoxClient client = new RecordingGetFilesBoxClient();
        final DispatchTestBoxDataStore store = new DispatchTestBoxDataStore(client);
        final DataStoreParams paramMap = new DataStoreParams();
        paramMap.put("root_folder_id", "  999  ");

        store.storeData(new DataConfig(), new TestCallback() {
            @Override
            void test(final DataStoreParams p, final Map<String, Object> dataMap) {
            }
        }, paramMap, new HashMap<>(), new HashMap<>());

        assertEquals("999", client.capturedFolder.getID());
    }

    private Map<String, String> getConfig() {
        final URL url = getClass().getClassLoader().getResource("config.json");
        if (url == null) {
            return null;
        }
        final File file = new File(url.getFile());
        final ObjectMapper mapper = new ObjectMapper();
        final Map<String, String> config = new LinkedHashMap<>();
        try {
            final JsonNode root = mapper.readTree(file);
            final JsonNode boxAppSettings = root.get("boxAppSettings");
            config.put(BoxClient.CLIENT_ID_PARAM, boxAppSettings.get("clientID").asText());
            config.put(BoxClient.CLIENT_SECRET_PARAM, boxAppSettings.get("clientSecret").asText());
            final JsonNode appAuth = boxAppSettings.get("appAuth");
            config.put(BoxClient.PUBLIC_KEY_ID_PARAM, appAuth.get("publicKeyID").asText());
            config.put(BoxClient.PRIVATE_KEY_PARAM, appAuth.get("privateKey").asText());
            config.put(BoxClient.PASSPHRASE_PARAM, appAuth.get("passphrase").asText());
            config.put(BoxClient.ENTERPRISE_ID_PARAM, root.get("enterpriseID").asText());
        } catch (final IOException e) {
            return null;
        }
        return config;
    }

    static abstract class TestCallback implements IndexUpdateCallback {
        private long documentSize = 0;
        private long executeTime = 0;

        abstract void test(DataStoreParams paramMap, Map<String, Object> dataMap);

        @Override
        public void store(DataStoreParams paramMap, Map<String, Object> dataMap) {
            final long startTime = System.currentTimeMillis();
            test(paramMap, dataMap);
            executeTime += System.currentTimeMillis() - startTime;
            documentSize++;
        }

        @Override
        public long getDocumentSize() {
            return documentSize;
        }

        @Override
        public long getExecuteTime() {
            return executeTime;
        }

        @Override
        public void commit() {
        }
    }

    /**
     * Testable subclass that exposes protected methods for testing
     */
    static class TestableBoxDataStore extends BoxDataStore {
        public Object createConfig(final DataStoreParams paramMap) {
            return new Config(paramMap);
        }

        public String callGetBoxNoteContents(final InputStream in) throws IOException {
            return getBoxNoteContents(in);
        }

        public java.util.concurrent.ExecutorService callNewFixedThreadPool(final int nThreads) {
            return newFixedThreadPool(nThreads);
        }

        public boolean callMatchesUrlFilter(final UrlFilter urlFilter, final String path) {
            return matchesUrlFilter(urlFilter, path);
        }

        public Map<String, Object> callBuildFolderMap(final Config config, final BoxClient client, final BoxAclResolver aclResolver,
                final Map<String, Object> defaultDataMap, final DocumentQuality quality, final BoxFolder folder) {
            return buildFolderMap(config, client, aclResolver, defaultDataMap, quality, folder);
        }

        public String callGetPath(final BoxItem.Info info) {
            return getPath(info);
        }
    }

    /**
     * Mock BoxClient for testing
     */
    static class MockBoxClient extends BoxClient {
        private String baseUrl = "https://app.box.com";

        public void setBaseUrl(final String url) {
            this.baseUrl = url;
        }

        @Override
        public String getBaseUrl() {
            return baseUrl;
        }
    }

    /**
     * A BoxClient whose file download always fails, driving the real (swallowed, since
     * ignore_error defaults to true) catch branch of {@link BoxDataStore#getFileContents}.
     */
    static class ThrowingContentBoxClient extends MockBoxClient {
        @Override
        public InputStream getFileInputStream(final BoxFile file) {
            throw new CrawlingAccessException("simulated download failure");
        }
    }

    /**
     * A BoxClient that returns a Box Note payload with neither "doc" nor "atext" - the
     * genuinely-empty case that {@link BoxNoteParser#parse} handles without throwing.
     */
    static class EmptyBoxNoteBoxClient extends MockBoxClient {
        @Override
        public InputStream getFileInputStream(final BoxFile file) {
            return new ByteArrayInputStream("{}".getBytes(StandardCharsets.UTF_8));
        }
    }

    /**
     * A BoxFile whose info and download URL are canned, so {@link BoxDataStore#storeFile} can run
     * end-to-end without any real Box API access.
     */
    static class FakeBoxFile extends BoxFile {
        private final String infoJson;
        /** How many times a collaboration listing was requested for this file. */
        int collaborationCalls;

        FakeBoxFile(final String id, final String infoJson) {
            super(null, id);
            this.infoJson = infoJson;
        }

        @Override
        public BoxFile.Info getInfo(final String... fields) {
            return this.new Info(infoJson);
        }

        @Override
        public URL getDownloadURL() {
            try {
                return new URL("https://app.box.com/download/" + getID());
            } catch (final MalformedURLException e) {
                throw new RuntimeException(e);
            }
        }

        @Override
        public List<BoxCollaboration.Info> getAllFileCollaborations() {
            // The real BoxFile implementation needs a client, which this fake file has none of. Counted so a test can pin that BoxDataStore.BoxFileAPI never issues
            // this request until a script actually asks for the collaborations.
            collaborationCalls++;
            return null;
        }
    }

    /**
     * A BoxDataStore that avoids the MimeTypeHelper container dependency (unrelated to the
     * degradation/release wiring under test) and records every {@link #releaseCrawled} call.
     */
    static class RecordingBoxDataStore extends BoxDataStore {
        final List<String> releasedIds = new ArrayList<>();

        @Override
        protected String getFileMimeType(final BoxFile.Info info) {
            return "text/plain";
        }

        @Override
        protected void releaseCrawled(final Set<String> crawledIds, final String fileId) {
            releasedIds.add(fileId);
            super.releaseCrawled(crawledIds, fileId);
        }
    }

    /**
     * A BoxFolder whose info is canned, so {@link BoxDataStore#buildFolderMap} and
     * {@link BoxDataStore#storeFolder} can run end-to-end without any real Box API access.
     */
    static class FakeBoxFolder extends BoxFolder {
        private final String infoJson;
        /** The fields array the most recent {@link #getInfo} call was actually given. */
        String[] lastRequestedFields;

        FakeBoxFolder(final String id, final String infoJson) {
            super(null, id);
            this.infoJson = infoJson;
        }

        @Override
        public BoxFolder.Info getInfo(final String... fields) {
            lastRequestedFields = fields;
            return this.new Info(infoJson);
        }
    }

    /** A {@link UrlFilter} whose match() result is canned. */
    static class SimpleUrlFilter implements UrlFilter {
        private final boolean matches;

        SimpleUrlFilter(final boolean matches) {
            this.matches = matches;
        }

        @Override
        public void init(final String sessionId) {
        }

        @Override
        public boolean match(final String url) {
            return matches;
        }

        @Override
        public void addInclude(final String urlPattern) {
        }

        @Override
        public void addExclude(final String urlPattern) {
        }

        @Override
        public void processUrl(final String url) {
        }

        @Override
        public void clear() {
        }
    }

    /**
     * A BoxClient whose {@link #getUsers}, {@link #forUser} and
     * {@link #getFiles(BoxFolder, String[], Consumer, Consumer)} are all recorded rather than
     * hitting the network, so {@link BoxDataStore#crawlFolder}, {@link BoxDataStore#crawlRootFolder}
     * and the {@code root_folder_id} branch of {@link BoxDataStore#storeData} can all be driven
     * end-to-end without any real Box API access.
     */
    static class RecordingGetFilesBoxClient extends MockBoxClient {
        BoxFolder capturedFolder;
        String[] capturedFields;
        Consumer<BoxFile> capturedFileConsumer;
        Consumer<BoxFolder> capturedFolderConsumer;
        boolean getUsersCalled;

        @Override
        public void getUsers(final String filterTerm, final Consumer<BoxUser.Info> consumer) {
            getUsersCalled = true;
            // No users to iterate - crawlUserFolders' body must complete without one.
        }

        @Override
        public BoxClient forUser(final String userId) {
            // Not expected to be reached by the tests that use this fake: root_folder_id never
            // impersonates, and the getUsers() override above never yields a user to call this for.
            return this;
        }

        @Override
        public void getFiles(final BoxFolder folder, final String[] fields, final Consumer<BoxFile> fileConsumer,
                final Consumer<BoxFolder> folderConsumer) {
            capturedFolder = folder;
            capturedFields = fields;
            capturedFileConsumer = fileConsumer;
            capturedFolderConsumer = folderConsumer;
        }
    }

    /**
     * A service-account {@link BoxClient} that enumerates two enterprise users and hands out a
     * distinct, recorded per-user client for each, so {@link BoxDataStore#crawlUserFolders}'s
     * consumer body can be driven without any real Box API access.
     */
    static class TwoUserBoxClient extends MockBoxClient {
        final Map<String, BoxClient> userClients = new LinkedHashMap<>();
        final List<String> forUserCalls = new ArrayList<>();

        @Override
        public void getUsers(final String filterTerm, final Consumer<BoxUser.Info> consumer) {
            consumer.accept(new BoxUser.Info("{\"type\":\"user\",\"id\":\"u1\"}"));
            consumer.accept(new BoxUser.Info("{\"type\":\"user\",\"id\":\"u2\"}"));
        }

        @Override
        public BoxClient forUser(final String userId) {
            forUserCalls.add(userId);
            final BoxClient userClient = new UserRootBoxClient(userId);
            userClients.put(userId, userClient);
            return userClient;
        }
    }

    /**
     * A service-account {@link BoxClient} with three users, each owning one file, where one user can fail at
     * impersonation and one at the folder listing.
     */
    static class FailingUserBoxClient extends MockBoxClient {
        final List<String> forUserCalls = new ArrayList<>();
        private final String failingForUser;
        private final String failingListing;

        FailingUserBoxClient(final String failingForUser, final String failingListing) {
            this.failingForUser = failingForUser;
            this.failingListing = failingListing;
        }

        RuntimeException failure() {
            return new BoxAPIError("simulated failure", new RequestInfo("GET", "https://api.box.com/2.0/folders/0", Map.of(), Map.of()),
                    new ResponseInfo(403, Map.of()));
        }

        @Override
        public void getUsers(final String filterTerm, final Consumer<BoxUser.Info> consumer) {
            for (final String id : List.of("u1", "u2", "u3")) {
                consumer.accept(new BoxUser.Info("{\"type\":\"user\",\"id\":\"" + id + "\"}"));
            }
        }

        @Override
        public BoxClient forUser(final String userId) {
            forUserCalls.add(userId);
            if (userId.equals(failingForUser)) {
                throw failure();
            }
            return new UserRootBoxClient(userId) {
                @Override
                public void getFiles(final BoxFolder folder, final String[] fields, final Consumer<BoxFile> fileConsumer,
                        final Consumer<BoxFolder> folderConsumer) {
                    if (userId.equals(failingListing)) {
                        throw failure();
                    }
                    fileConsumer.accept(new FakeBoxFile("file-" + userId,
                            "{\"type\":\"file\",\"id\":\"file-" + userId + "\",\"name\":\"" + userId
                                    + ".txt\",\"size\":100,\"has_collaborations\":false,"
                                    + "\"path_collection\":{\"total_count\":0,\"entries\":[]}}"));
                }
            };
        }
    }

    /**
     * A per-user {@link BoxClient} whose root folder is canned and carries the user id, so a test
     * can tell which user's tree a crawl was actually started from.
     */
    static class UserRootBoxClient extends MockBoxClient {
        private final String userId;

        UserRootBoxClient(final String userId) {
            this.userId = userId;
        }

        @Override
        public BoxFolder getRootFolder() {
            return new FakeBoxFolder("root-" + userId, "{}");
        }
    }

    /**
     * A BoxDataStore that records which client and which root folder each {@link #crawlFolder}
     * was handed, without running the real walk.
     */
    static class UserCrawlRecordingBoxDataStore extends BoxDataStore {
        final List<BoxClient> crawlClients = new java.util.concurrent.CopyOnWriteArrayList<>();
        final List<String> crawlFolderIds = new java.util.concurrent.CopyOnWriteArrayList<>();

        @Override
        protected void crawlFolder(final DataConfig dataConfig, final IndexUpdateCallback callback, final Config config,
                final DataStoreParams paramMap, final Map<String, String> scriptMap, final Map<String, Object> defaultDataMap,
                final BoxClient client, final BoxFolder rootFolder, final BoxAclResolver aclResolver, final Set<String> crawledIds,
                final ExecutorService executorService, final long readInterval) {
            crawlClients.add(client);
            crawlFolderIds.add(rootFolder.getID());
        }

        /** See {@link RecordingStoreBoxDataStore#setAliveForTest(boolean)} for why this wrapper is needed. */
        void setAliveForTest(final boolean value) {
            this.alive = value;
        }
    }

    /** A BoxDataStore whose {@link #createClient} returns a pre-built client instead of a real one. */
    static class DispatchTestBoxDataStore extends BoxDataStore {
        private final BoxClient client;

        DispatchTestBoxDataStore(final BoxClient client) {
            this.client = client;
        }

        @Override
        protected BoxClient createClient(final DataStoreParams paramMap) {
            return client;
        }
    }

    /** A BoxDataStore that records the executor {@link #newFixedThreadPool} last created. */
    static class ExecutorCapturingBoxDataStore extends BoxDataStore {
        ExecutorService lastExecutorService;

        @Override
        protected ExecutorService newFixedThreadPool(final int nThreads) {
            lastExecutorService = super.newFixedThreadPool(nThreads);
            return lastExecutorService;
        }
    }

    /**
     * A BoxDataStore that skips the real storeFile/storeFolder pipeline - and the container
     * components it needs - recording instead which item ids reach each, and that skips the real
     * {@link #sleep} so the read_interval throttle can be asserted without an actual delay. Used
     * to test {@link BoxDataStore#crawlFolder}'s own wiring (the alive check, the markCrawled
     * claim, the executor hand-off, and the throttle) in isolation from storeFile/storeFolder's
     * own correctness, which is covered elsewhere.
     */
    static class RecordingStoreBoxDataStore extends BoxDataStore {
        final List<String> storedFileIds = new java.util.concurrent.CopyOnWriteArrayList<>();
        final List<String> storedFolderIds = new java.util.concurrent.CopyOnWriteArrayList<>();
        final AtomicInteger sleepCalls = new AtomicInteger();

        @Override
        protected void storeFile(final DataConfig dataConfig, final IndexUpdateCallback callback, final Config config,
                final DataStoreParams paramMap, final Map<String, String> scriptMap, final Map<String, Object> defaultDataMap,
                final BoxClient client, final BoxAclResolver aclResolver, final Set<String> crawledIds, final BoxFile file) {
            storedFileIds.add(file.getID());
        }

        @Override
        protected void storeFolder(final DataConfig dataConfig, final IndexUpdateCallback callback, final Config config,
                final DataStoreParams paramMap, final Map<String, String> scriptMap, final Map<String, Object> defaultDataMap,
                final BoxClient client, final BoxAclResolver aclResolver, final Set<String> crawledIds, final BoxFolder folder) {
            storedFolderIds.add(folder.getID());
        }

        @Override
        protected void sleep(final long millis) {
            sleepCalls.incrementAndGet();
        }

        /**
         * Sets {@code alive}, inherited from {@link org.codelibs.fess.ds.AbstractDataStore} in a
         * different package: {@code protected} cross-package access is only legal from within a
         * subclass's own code, so the test class itself cannot reach the field directly and needs
         * this wrapper.
         */
        void setAliveForTest(final boolean value) {
            this.alive = value;
        }
    }

    // --- warnings about permissions that will not take effect ---

    @Test
    public void test_storeData_guestRoleInDataConfig_warnsOnce() {
        final List<String> warnings = permissionWarnings(Map.of("role", "file.roles"), "Rguest");

        assertEquals(1, warnings.size());
        assertTrue(warnings.get(0), warnings.get(0).contains("Remove {role}guest"));
    }

    @Test
    public void test_storeData_noRoleScript_warnsOnce() {
        final List<String> warnings = permissionWarnings(Map.of("title", "file.name"), "Radmin");

        assertEquals(1, warnings.size());
        assertTrue(warnings.get(0), warnings.get(0).contains("role=file.roles"));
    }

    @Test
    public void test_storeData_roleScriptAndRestrictedDataConfig_noWarning() {
        assertEquals(List.of(), permissionWarnings(Map.of("role", "file.roles"), "Radmin"));
    }

    @Test
    public void test_storeData_roleScriptWithoutFileRoles_noGuestWarning() {
        assertEquals(List.of(), permissionWarnings(Map.of("role", "file.api.collaborationRoles"), "Rguest"));
    }

    /** Crawls an empty root folder and returns the data store's WARN messages about search permissions. */
    private List<String> permissionWarnings(final Map<String, String> scriptMap, final String dataConfigRole) {
        final SystemHelper helper = new SystemHelper();
        ComponentUtil.register(helper, "systemHelper");
        ComponentUtil.register(new PermissionHelper() {
            {
                this.systemHelper = helper;
            }
        }, "permissionHelper");
        final DataStoreParams paramMap = new DataStoreParams();
        paramMap.put("root_folder_id", "999");
        final Map<String, Object> defaultDataMap = new HashMap<>();
        defaultDataMap.put(ComponentUtil.getFessConfig().getIndexFieldRole(), new ArrayList<>(List.of(dataConfigRole)));

        final TestLogAppender log = TestLogAppender.attachTo(BoxDataStore.class);
        try {
            new DispatchTestBoxDataStore(new RecordingGetFilesBoxClient()).storeData(new DataConfig(), new TestCallback() {
                @Override
                void test(final DataStoreParams p, final Map<String, Object> dataMap) {
                }
            }, paramMap, scriptMap, defaultDataMap);
            return log.messagesAt(Level.WARN).stream().filter(m -> m.contains("role")).toList();
        } finally {
            log.detach();
        }
    }
}
