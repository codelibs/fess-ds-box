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

import java.io.PrintWriter;
import java.io.StringWriter;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketException;
import java.net.SocketTimeoutException;
import java.security.KeyPairGenerator;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.stream.Collectors;

import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.Logger;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.Property;
import org.bouncycastle.jce.provider.BouncyCastleProvider;
import org.bouncycastle.openssl.PKCS8Generator;
import org.bouncycastle.openssl.jcajce.JcaPEMWriter;
import org.bouncycastle.openssl.jcajce.JcaPKCS8Generator;
import org.bouncycastle.openssl.jcajce.JceOpenSSLPKCS8EncryptorBuilder;
import org.codelibs.fess.crawler.client.AbstractCrawlerClient;
import org.codelibs.fess.crawler.exception.CrawlingAccessException;
import org.codelibs.fess.ds.box.UnitDsTestCase;
import org.codelibs.fess.ds.box.model.BoxCollaboration;
import org.codelibs.fess.ds.box.model.BoxFile;
import org.codelibs.fess.ds.box.model.BoxFolder;
import org.codelibs.fess.ds.box.model.BoxItem;
import org.codelibs.fess.exception.DataStoreException;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInfo;

import com.box.sdkgen.box.developertokenauth.BoxDeveloperTokenAuth;
import com.box.sdkgen.box.errors.BoxAPIError;
import com.box.sdkgen.box.errors.BoxSDKError;
import com.box.sdkgen.box.errors.RequestInfo;
import com.box.sdkgen.box.errors.ResponseInfo;
import com.box.sdkgen.networking.boxnetworkclient.BoxNetworkClient;
import com.box.sdkgen.networking.fetchoptions.FetchOptions;
import com.box.sdkgen.networking.fetchresponse.FetchResponse;
import com.box.sdkgen.networking.network.NetworkSession;
import com.box.sdkgen.networking.networkclient.NetworkClient;
import com.box.sdkgen.networking.retries.BoxRetryStrategy;
import com.box.sdkgen.schemas.accesstoken.AccessToken;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;

import okhttp3.Credentials;
import okhttp3.MediaType;
import okhttp3.OkHttpClient;
import okhttp3.Protocol;
import okhttp3.Request;
import okhttp3.ResponseBody;
import okio.Buffer;

public class BoxClientTest extends UnitDsTestCase {

    @Override
    public String prepareConfigFile() {
        return "test_app.xml";
    }

    @Override
    public boolean isSuppressTestCaseTransaction() {
        return true;
    }

    @Test
    public void test_initialization() {
        final BoxClient client = new BoxClient();
        final Map<String, Object> params = createValidParams();
        client.setInitParameterMap(params);

        // Verify that setInitParameterMap works correctly
        assertNotNull(client);
    }

    @Test
    public void test_getBaseUrl_default() {
        final BoxClient client = new BoxClient();
        final Map<String, Object> params = createValidParams();
        client.setInitParameterMap(params);

        try {
            client.init();
            assertEquals("https://app.box.com", client.getBaseUrl());
        } catch (final DataStoreException e) {
            // Expected when connection cannot be established in test environment
            assertTrue(e.getMessage().contains("Failed to create new connection"));
        } finally {
            client.close();
        }
    }

    @Test
    public void test_getBaseUrl_custom() {
        final BoxClient client = new BoxClient();
        final Map<String, Object> params = createValidParams();
        params.put("base_url", "https://custom.box.com");
        client.setInitParameterMap(params);

        try {
            client.init();
            assertEquals("https://custom.box.com", client.getBaseUrl());
        } catch (final DataStoreException e) {
            // Expected when connection cannot be established in test environment
            assertTrue(e.getMessage().contains("Failed to create new connection"));
        } finally {
            client.close();
        }
    }

    @Test
    public void test_init_missingClientId() {
        final BoxClient client = new BoxClient();
        final Map<String, Object> params = createValidParams();
        params.remove("client_id"); // Remove required parameter
        client.setInitParameterMap(params);

        try {
            client.init();
            fail("Should throw DataStoreException for missing client_id");
        } catch (final DataStoreException e) {
            assertTrue(e.getMessage().contains("is required"));
        } finally {
            client.close();
        }
    }

    @Test
    public void test_init_missingClientSecret() {
        final BoxClient client = new BoxClient();
        final Map<String, Object> params = createValidParams();
        params.remove("client_secret");
        client.setInitParameterMap(params);

        try {
            client.init();
            fail("Should throw DataStoreException for missing client_secret");
        } catch (final DataStoreException e) {
            assertTrue(e.getMessage().contains("is required"));
        } finally {
            client.close();
        }
    }

    @Test
    public void test_init_missingPublicKeyId() {
        final BoxClient client = new BoxClient();
        final Map<String, Object> params = createValidParams();
        params.remove("public_key_id");
        client.setInitParameterMap(params);

        try {
            client.init();
            fail("Should throw DataStoreException for missing public_key_id");
        } catch (final DataStoreException e) {
            assertTrue(e.getMessage().contains("is required"));
        } finally {
            client.close();
        }
    }

    @Test
    public void test_init_missingPrivateKey() {
        final BoxClient client = new BoxClient();
        final Map<String, Object> params = createValidParams();
        params.remove("private_key");
        client.setInitParameterMap(params);

        try {
            client.init();
            fail("Should throw DataStoreException for missing private_key");
        } catch (final DataStoreException e) {
            assertTrue(e.getMessage().contains("is required"));
        } finally {
            client.close();
        }
    }

    @Test
    public void test_init_missingPassphrase() {
        final BoxClient client = new BoxClient();
        final Map<String, Object> params = createValidParams();
        params.remove("passphrase");
        client.setInitParameterMap(params);

        try {
            client.init();
            fail("Should throw DataStoreException for missing passphrase");
        } catch (final DataStoreException e) {
            assertTrue(e.getMessage().contains("is required"));
        } finally {
            client.close();
        }
    }

    @Test
    public void test_init_missingEnterpriseId() {
        final BoxClient client = new BoxClient();
        final Map<String, Object> params = createValidParams();
        params.remove("enterprise_id");
        client.setInitParameterMap(params);

        try {
            client.init();
            fail("Should throw DataStoreException for missing enterprise_id");
        } catch (final DataStoreException e) {
            assertTrue(e.getMessage().contains("is required"));
        } finally {
            client.close();
        }
    }

    @Test
    public void test_close() {
        final BoxClient client = new BoxClient();
        // close should not throw exception even if not initialized
        try {
            client.close();
        } catch (final Exception e) {
            fail("close() should not throw exception: " + e.getMessage());
        }
    }

    @Test
    public void test_close_failingRevokeDoesNotPropagate() {
        // storeData wraps the client in try-with-resources, so a revoke that throws at the very
        // end of an otherwise successful crawl would fail the whole job after every document had
        // already been indexed.
        final RecordingAuth auth = new RecordingAuth(true);
        final BoxClient client = new BoxClient();
        client.connection = new com.box.sdkgen.client.BoxClient(auth);

        try {
            client.close();
        } catch (final Exception e) {
            fail("a failing revokeToken() must not propagate out of close(): " + e);
        }

        assertEquals("close() must still have attempted the revoke", 1, auth.revocations);
    }

    @Test
    public void test_close_revokesTheToken() {
        // The complement of the test above: swallowing the failure must not have turned into
        // skipping the call.
        final RecordingAuth auth = new RecordingAuth(false);
        final BoxClient client = new BoxClient();
        client.connection = new com.box.sdkgen.client.BoxClient(auth);

        client.close();

        assertEquals("close() must revoke the access token", 1, auth.revocations);
    }

    /** An authentication that needs no network and records what is asked of it. */
    static class RecordingAuth extends BoxDeveloperTokenAuth {
        private final boolean failingRevoke;
        int revocations;
        int refreshes;

        RecordingAuth(final boolean failingRevoke) {
            super("dummy-token");
            this.failingRevoke = failingRevoke;
        }

        @Override
        public AccessToken refreshToken(final NetworkSession networkSession) {
            refreshes++;
            return retrieveToken(networkSession);
        }

        @Override
        public void revokeToken(final NetworkSession networkSession) {
            revocations++;
            if (failingRevoke) {
                throw new BoxSDKError("simulated revoke failure");
            }
        }
    }

    private static NetworkSession networkSessionOf(final Map<String, Object> params) {
        final BoxClient client = new BoxClient();
        client.setInitParameterMap(params);
        return client.newNetworkSession();
    }

    private static OkHttpClient httpClientOf(final NetworkSession networkSession) {
        return ((BoxNetworkClient) networkSession.getNetworkClient()).getHttpClient();
    }

    @Test
    public void test_newNetworkSession_defaultsHaveNoTimeoutAndRetryFiveTimes() {
        final NetworkSession session = networkSessionOf(new HashMap<>());

        // connect_timeout/read_timeout were never set: wait without limit, as before
        assertEquals(0, httpClientOf(session).connectTimeoutMillis());
        assertEquals(0, httpClientOf(session).readTimeoutMillis());
        assertNull(httpClientOf(session).proxy());
        // max_retry_attempts counts retries, the SDK counts attempts
        final BoxRetryStrategy retryStrategy = (BoxRetryStrategy) session.getRetryStrategy();
        assertEquals(6, retryStrategy.getMaxAttempts());
        assertEquals("a network error is not retried", 0, retryStrategy.getMaxRetriesOnException());
    }

    @Test
    public void test_newNetworkSession_appliesPositiveTimeouts() {
        final Map<String, Object> params = new HashMap<>();
        params.put("connect_timeout", "1234");
        params.put("read_timeout", "5678");

        final OkHttpClient httpClient = httpClientOf(networkSessionOf(params));

        assertEquals(1234, httpClient.connectTimeoutMillis());
        assertEquals(5678, httpClient.readTimeoutMillis());
    }

    @Test
    public void test_newNetworkSession_zeroOrNegativeTimeoutsMeanNoTimeout() {
        final Map<String, Object> params = new HashMap<>();
        params.put("connect_timeout", "0");
        params.put("read_timeout", "-1");

        final OkHttpClient httpClient = httpClientOf(networkSessionOf(params));

        assertEquals(0, httpClient.connectTimeoutMillis());
        assertEquals(0, httpClient.readTimeoutMillis());
    }

    @Test
    public void test_newNetworkSession_appliesCustomMaxRetryAttempts() {
        final Map<String, Object> params = new HashMap<>();
        params.put("max_retry_attempts", "9");

        assertEquals(10, ((BoxRetryStrategy) networkSessionOf(params).getRetryStrategy()).getMaxAttempts());
    }

    private static Request tunnelRequest() {
        return new Request.Builder().url("https://api.box.com/").build();
    }

    private static okhttp3.Response proxyChallenge(final Request request) {
        return new okhttp3.Response.Builder().request(request).protocol(Protocol.HTTP_1_1).code(407).message("auth required").build();
    }

    @Test
    public void test_newNetworkSession_appliesProxyBasicAuthWhenHostPortUserAndPasswordPresent() throws Exception {
        final Map<String, Object> params = new HashMap<>();
        params.put("proxy_host", "proxy.example.com");
        params.put("proxy_port", "8080");
        params.put("proxy_username", "proxy_user");
        params.put("proxy_password", "proxy_pass");

        final OkHttpClient httpClient = httpClientOf(networkSessionOf(params));

        final InetSocketAddress address = (InetSocketAddress) httpClient.proxy().address();
        assertEquals("proxy.example.com", address.getHostName());
        assertEquals(8080, address.getPort());
        final Request authenticated = httpClient.proxyAuthenticator().authenticate(null, proxyChallenge(tunnelRequest()));
        assertEquals(Credentials.basic("proxy_user", "proxy_pass"), authenticated.header("Proxy-Authorization"));
        assertNull("rejected credentials must not be sent again",
                httpClient.proxyAuthenticator().authenticate(null, proxyChallenge(authenticated)));
    }

    @Test
    public void test_newNetworkSession_skipsProxyAuthWithoutProxyHostAndPort() throws Exception {
        final Map<String, Object> params = new HashMap<>();
        // Username and password given, but no proxy host/port - there is no proxy to
        // authenticate against, so neither must be applied.
        params.put("proxy_username", "proxy_user");
        params.put("proxy_password", "proxy_pass");

        final OkHttpClient httpClient = httpClientOf(networkSessionOf(params));

        assertNull(httpClient.proxy());
        assertNull(httpClient.proxyAuthenticator().authenticate(null, proxyChallenge(tunnelRequest())));
    }

    @Test
    public void test_newNetworkSession_skipsProxyAuthWhenOnlyUsernameGiven() throws Exception {
        final Map<String, Object> params = new HashMap<>();
        params.put("proxy_host", "proxy.example.com");
        params.put("proxy_port", "8080");
        params.put("proxy_username", "proxy_user");
        // proxy_password intentionally omitted

        final OkHttpClient httpClient = httpClientOf(networkSessionOf(params));

        assertNotNull("the proxy itself must still be set", httpClient.proxy());
        assertNull("basic auth must not be applied with only a username",
                httpClient.proxyAuthenticator().authenticate(null, proxyChallenge(tunnelRequest())));
    }

    // --- retries and the access token ---

    private static FetchResponse response(final int status) {
        return new FetchResponse.Builder(status, new HashMap<>()).build();
    }

    @Test
    public void test_apiRetryStrategy_leaves401ToThePluginAndRetries429() {
        final BoxClient.ApiRetryStrategy strategy = new BoxClient.ApiRetryStrategy(2);
        final RecordingAuth auth = new RecordingAuth(false);
        final FetchOptions options = new FetchOptions.Builder("https://api.box.com/2.0/files/1", "GET").auth(auth).build();

        assertFalse(strategy.shouldRetry(options, response(401), 1));
        assertEquals("the SDK must not exchange tokens on its own for a 401", 0, auth.refreshes);
        assertTrue(strategy.shouldRetry(options, response(429), 1));
        assertTrue(strategy.shouldRetry(options, response(503), 2));
        assertFalse("max_retry_attempts=2 allows three attempts", strategy.shouldRetry(options, response(429), 3));
        assertFalse(strategy.shouldRetry(options, response(404), 1));
    }

    @Test
    public void test_apiRetryStrategy_negativeRetryCountStillSendsOnce() {
        assertEquals(1, new BoxClient.ApiRetryStrategy(-1).getMaxAttempts());
    }

    private static AccessToken token(final long expiresIn) {
        return new AccessToken.Builder().accessToken("t" + expiresIn).expiresIn(expiresIn).build();
    }

    @Test
    public void test_expiringTokenStorage_dropsATokenShortlyBeforeItExpires() {
        final BoxClient.ExpiringTokenStorage storage = new BoxClient.ExpiringTokenStorage();
        assertNull(storage.get());

        storage.store(token(3600));
        assertEquals("t3600", storage.get().getAccessToken());

        storage.store(token(59));
        assertNull("a token about to expire must be replaced before Box rejects it", storage.get());

        storage.store(token(3600));
        storage.clear();
        assertNull(storage.get());
    }

    @Test
    public void test_createConnection_rebuildReplacesTheToken() {
        final RecordingAuth auth = new RecordingAuth(false);
        final BoxClient client = new BoxClient();
        client.setInitParameterMap(new HashMap<>());
        client.auth = auth;
        client.impersonatedUserId = "user-1";

        client.createConnection();
        assertEquals("the first connection uses the stored token", 0, auth.refreshes);

        client.createConnection();
        assertEquals("a rebuild follows a 401, so it must not reuse the rejected token", 1, auth.refreshes);
    }

    // --- requests and pagination ---

    /** A client whose requests are answered from a queue of JSON bodies instead of Box. */
    private static BoxClient stubbedClient(final List<FetchOptions> requests, final String... bodies) {
        final Deque<String> queue = new ArrayDeque<>(List.of(bodies));
        final NetworkClient networkClient = options -> {
            requests.add(options);
            try {
                return new FetchResponse.Builder(200, new HashMap<>()).data(new ObjectMapper().readTree(queue.removeFirst())).build();
            } catch (final JsonProcessingException e) {
                throw new IllegalStateException(e);
            }
        };
        final BoxClient client = new BoxClient();
        client.setInitParameterMap(new HashMap<>());
        client.auth = new RecordingAuth(false);
        client.networkSession = new NetworkSession.Builder().networkClient(networkClient).build();
        client.connection = client.newConnection();
        client.maxRetryCount = 1;
        return client;
    }

    @Test
    public void test_getUsers_pagesByOffset() {
        final List<FetchOptions> requests = new ArrayList<>();
        final BoxClient client = stubbedClient(requests,
                "{\"total_count\":1001,\"offset\":0,\"limit\":1000,\"entries\":[{\"type\":\"user\",\"id\":\"u1\",\"login\":\"a@example.com\"}]}",
                "{\"total_count\":1001,\"offset\":1000,\"limit\":1000,\"entries\":[{\"type\":\"user\",\"id\":\"u2\"}]}");
        final List<String> ids = new ArrayList<>();

        client.getUsers("a", user -> ids.add(user.getID()));

        assertEquals(List.of("u1", "u2"), ids);
        assertEquals(2, requests.size());
        assertEquals("a", requests.get(0).getParams().get("filter_term"));
        assertEquals("0", requests.get(0).getParams().get("offset"));
        assertEquals("1000", requests.get(1).getParams().get("offset"));
    }

    @Test
    public void test_getChildren_followsMarkers() {
        final List<FetchOptions> requests = new ArrayList<>();
        final BoxClient client = stubbedClient(requests,
                "{\"entries\":[{\"type\":\"file\",\"id\":\"f1\",\"name\":\"a.txt\"}],\"next_marker\":\"m1\"}",
                "{\"entries\":[],\"next_marker\":\"m2\"}", "{\"entries\":[{\"type\":\"web_link\",\"id\":\"w1\"}],\"next_marker\":null}");
        final List<String> items = new ArrayList<>();

        client.getRootFolder().getChildren("type", "id", "name").forEach(info -> items.add(info.getType() + ":" + info.getID()));

        assertEquals(List.of("file:f1", "web_link:w1"), items);
        assertEquals(3, requests.size());
        assertEquals("type,id,name", requests.get(0).getParams().get("fields"));
        assertEquals("true", requests.get(0).getParams().get("usemarker"));
        assertNull(requests.get(0).getParams().get("marker"));
        assertEquals("m2", requests.get(2).getParams().get("marker"));
    }

    @Test
    public void test_getFileCollaborations_followsMarkers() {
        final List<FetchOptions> requests = new ArrayList<>();
        final BoxClient client =
                stubbedClient(requests, "{\"entries\":[{\"type\":\"collaboration\",\"id\":\"c1\"}],\"next_marker\":\"m1\"}",
                        "{\"entries\":[{\"type\":\"collaboration\",\"id\":\"c2\"}],\"next_marker\":\"\"}");

        final List<BoxCollaboration.Info> collaborations = client.getFileCollaborations("f1");

        assertEquals(List.of("c1", "c2"), collaborations.stream().map(BoxCollaboration.Info::getID).collect(Collectors.toList()));
        assertEquals("m1", requests.get(1).getParams().get("marker"));
    }

    @Test
    public void test_getFileJson_requestsTheFields() {
        final List<FetchOptions> requests = new ArrayList<>();
        final BoxClient client = stubbedClient(requests, "{\"type\":\"file\",\"id\":\"f1\",\"name\":\"a.txt\",\"size\":12}");

        final BoxFile.Info info = new BoxFile(client, "f1").getInfo("name", "size");

        assertEquals("a.txt", info.getName());
        assertEquals(12L, info.getSize());
        assertEquals("name,size", requests.get(0).getParams().get("fields"));
        assertTrue(requests.get(0).getUrl(), requests.get(0).getUrl().endsWith("/2.0/files/f1"));
    }

    // --- getFiles(BoxFolder, String[], Consumer<BoxFile>, Consumer<BoxFolder>) ---

    private static final String[] TEST_FIELDS = { "type", "id", "name" };

    private static BoxItem.Info fileInfo(final String id) {
        return new BoxFile(null, id).new Info("{\"type\":\"file\",\"id\":\"" + id + "\"}");
    }

    private static BoxAPIError apiError(final int status) {
        return new BoxAPIError("Status " + status, new RequestInfo("GET", "https://api.box.com/2.0/files/1", Map.of(), Map.of()),
                new ResponseInfo(status, Map.of()));
    }

    private static BoxItem.Info folderInfo(final String id) {
        return new BoxFolder(null, id).new Info("{\"type\":\"folder\",\"id\":\"" + id + "\"}");
    }

    /** A {@link BoxFolder} whose children are canned, so recursion needs no network access. */
    static class RecordingFolder extends BoxFolder {
        private final List<BoxItem.Info> children;

        RecordingFolder(final String id, final List<BoxItem.Info> children) {
            super(null, id);
            this.children = children;
        }

        @Override
        public Iterable<BoxItem.Info> getChildren(final String... fields) {
            return children;
        }
    }

    /**
     * A {@link BoxClient} whose {@link #getFolder(String)} returns pre-registered
     * {@link RecordingFolder}s instead of a fresh, network-backed {@link BoxFolder} - this is
     * what lets a multi-level recursion run entirely offline.
     */
    static class FolderLookupBoxClient extends BoxClient {
        private final Map<String, BoxFolder> foldersById = new HashMap<>();

        void registerFolder(final BoxFolder folder) {
            foldersById.put(folder.getID(), folder);
        }

        @Override
        public BoxFolder getFolder(final String folderId) {
            final BoxFolder folder = foldersById.get(folderId);
            return folder != null ? folder : super.getFolder(folderId);
        }
    }

    /**
     * A {@link FolderLookupBoxClient} that records what the 4-arg {@link #getFiles} was actually
     * called with, so a test driving the 3-arg convenience overload can assert what it delegated
     * to, rather than only checking outcomes (file ids) that would be unaffected by the overload
     * delegating with the wrong folder consumer.
     */
    static class FolderConsumerCapturingBoxClient extends FolderLookupBoxClient {
        boolean fourArgInvoked;
        Consumer<BoxFolder> lastFolderConsumer;

        @Override
        public void getFiles(final BoxFolder folder, final String[] fields, final Consumer<BoxFile> fileConsumer,
                final Consumer<BoxFolder> folderConsumer) {
            fourArgInvoked = true;
            lastFolderConsumer = folderConsumer;
            super.getFiles(folder, fields, fileConsumer, folderConsumer);
        }
    }

    /** Builds a two-level tree: root -> [file f1, folder d1], d1 -> [file f2]. */
    private FolderLookupBoxClient newTreeClient() {
        final RecordingFolder d1 = new RecordingFolder("d1", List.of(fileInfo("f2")));
        final FolderLookupBoxClient client = new FolderLookupBoxClient();
        // init() is never called in this test - it needs real JWT credentials - so
        // maxRetryCount defaults to 0, and the per-item retry loop in getFiles would then never
        // run its body at all, silently dropping every child. Set it explicitly instead.
        client.maxRetryCount = 1;
        client.registerFolder(d1);
        return client;
    }

    private RecordingFolder rootFolder() {
        return new RecordingFolder("root", List.of(fileInfo("f1"), folderInfo("d1")));
    }

    @Test
    public void test_getFiles_fourArg_emitsFilesAndFoldersWhenFolderConsumerProvided() {
        final FolderLookupBoxClient client = newTreeClient();
        final List<String> fileIds = new ArrayList<>();
        final List<String> folderIds = new ArrayList<>();

        client.getFiles(rootFolder(), TEST_FIELDS, f -> fileIds.add(f.getID()), d -> folderIds.add(d.getID()));

        assertEquals(List.of("f1", "f2"), fileIds);
        assertEquals(List.of("d1"), folderIds);
    }

    @Test
    public void test_getFiles_fourArg_stillFindsNestedFilesWhenFolderConsumerNull() {
        // The core regression guard: a caller who does not want folders must see exactly the
        // same files as before - recursion must not depend on the folder consumer.
        final FolderLookupBoxClient client = newTreeClient();
        final List<String> fileIds = new ArrayList<>();

        client.getFiles(rootFolder(), TEST_FIELDS, f -> fileIds.add(f.getID()), null);

        assertEquals(List.of("f1", "f2"), fileIds);
    }

    @Test
    public void test_getFiles_threeArgOverload_delegatesToFourArgWithNullFolderConsumer() {
        // Asserting only file ids (as this test previously did) would pass even if the 3-arg
        // overload delegated with a non-null folder consumer, since nothing here would be
        // affected by that. Intercept the 4-arg call the 3-arg overload delegates to instead, and
        // assert what it actually received.
        final FolderConsumerCapturingBoxClient client = new FolderConsumerCapturingBoxClient();
        client.maxRetryCount = 1;
        client.registerFolder(new RecordingFolder("d1", List.of(fileInfo("f2"))));
        final List<String> fileIds = new ArrayList<>();

        final Consumer<BoxFile> fileConsumer = f -> fileIds.add(f.getID());
        client.getFiles(rootFolder(), TEST_FIELDS, fileConsumer);

        assertTrue("the 3-arg overload must delegate to the 4-arg method", client.fourArgInvoked);
        assertNull("the 3-arg overload must delegate with a null folder consumer", client.lastFolderConsumer);
        assertEquals(List.of("f1", "f2"), fileIds);
    }

    // --- getFiles: the 401 retry loop ---

    /**
     * A {@link FolderLookupBoxClient} that records - instead of performing - the two side effects
     * of a retry: rebuilding the connection (a JWT token exchange) and waiting between attempts.
     */
    static class RetryRecordingBoxClient extends FolderLookupBoxClient {
        int reconnects;
        int sleeps;

        @Override
        protected void createConnection() {
            reconnects++;
        }

        @Override
        protected void sleepForRetry() {
            sleeps++;
        }
    }

    @Test
    public void test_getFiles_persistent401_sleepsBetweenAttemptsAndGivesUpWithAWarning() {
        // Every attempt rebuilds the connection, so without a pause a persistently-401 item
        // would burn max_retry_count JWT token exchanges back to back against an API limited to
        // 1000 requests per minute per user. And when the loop is exhausted the item simply
        // vanishes, so at minimum it must say so.
        final RetryRecordingBoxClient client = new RetryRecordingBoxClient();
        client.maxRetryCount = 3;
        final AtomicInteger attempts = new AtomicInteger();
        final List<String> warnings = new ArrayList<>();

        final CapturingAppender appender = CapturingAppender.attachTo(BoxClient.class, warnings);
        try {
            client.getFiles(new RecordingFolder("root", List.of(fileInfo("f1"))), TEST_FIELDS, f -> {
                attempts.incrementAndGet();
                throw apiError(401);
            });
        } finally {
            appender.detach();
        }

        assertEquals("the item must be attempted max_retry_count times", 3, attempts.get());
        // Only between attempts: the last failure has no attempt after it to prepare for.
        assertEquals("the connection must be rebuilt between attempts, not after the last one", 2, client.reconnects);
        assertEquals("every retry must be preceded by a wait", 2, client.sleeps);
        assertTrue("the crawl must learn that an item was not seen", client.hasSkippedItems());
        assertEquals("giving up must be logged exactly once", 1, warnings.size());
        assertTrue("the warning must name the item that was skipped: " + warnings, warnings.get(0).contains("f1"));
    }

    @Test
    public void test_getFiles_success_neitherSleepsNorWarns() {
        // The complement: the backoff and the give-up warning must not fire on the happy path.
        final RetryRecordingBoxClient client = new RetryRecordingBoxClient();
        client.maxRetryCount = 3;
        final List<String> fileIds = new ArrayList<>();
        final List<String> warnings = new ArrayList<>();

        final CapturingAppender appender = CapturingAppender.attachTo(BoxClient.class, warnings);
        try {
            client.getFiles(new RecordingFolder("root", List.of(fileInfo("f1"))), TEST_FIELDS, f -> fileIds.add(f.getID()));
        } finally {
            appender.detach();
        }

        assertEquals(List.of("f1"), fileIds);
        assertEquals("a successful item must not wait", 0, client.sleeps);
        assertEquals("a successful item must not rebuild the connection", 0, client.reconnects);
        assertEquals("a successful item must not warn: " + warnings, 0, warnings.size());
    }

    /** Collects the formatted message of every WARN event a logger emits while attached. */
    static class CapturingAppender extends AbstractAppender {
        private final List<String> messages;
        private final Logger target;

        private CapturingAppender(final Logger target, final List<String> messages) {
            super("BoxClientTestCapture", null, null, true, Property.EMPTY_ARRAY);
            this.target = target;
            this.messages = messages;
        }

        static CapturingAppender attachTo(final Class<?> clazz, final List<String> messages) {
            final Logger target = (Logger) LogManager.getLogger(clazz);
            final CapturingAppender appender = new CapturingAppender(target, messages);
            appender.start();
            target.addAppender(appender);
            return appender;
        }

        void detach() {
            target.removeAppender(this);
            stop();
        }

        @Override
        public void append(final LogEvent event) {
            if (Level.WARN.equals(event.getLevel())) {
                messages.add(event.getMessage().getFormattedMessage());
            }
        }
    }

    // --- createConnection: the failure message keeps the cause ---

    private BoxClient newFailingClient(final RuntimeException failure) {
        final SeamBoxClient client = new SeamBoxClient() {
            @Override
            protected com.box.sdkgen.client.BoxClient newConnection() {
                throw failure;
            }
        };
        client.setInitParameterMap(new HashMap<>());
        return client;
    }

    @Test
    public void test_createConnection_boxApiExceptionKeepsCause() {
        final BoxSDKError failure = new BoxSDKError("Connection reset", new SocketException("Connection reset"));
        try {
            newFailingClient(failure).createConnection();
            fail();
        } catch (final DataStoreException e) {
            assertTrue(e.getMessage(), e.getMessage().contains("Failed to create new connection"));
            assertTrue(e.getMessage(), e.getMessage().contains("java.net.SocketException: Connection reset"));
            assertSame(failure, e.getCause());
        }
    }

    @Test
    public void test_createConnection_boxApiErrorReportsTheStatus() {
        try {
            newFailingClient(apiError(401)).createConnection();
            fail();
        } catch (final DataStoreException e) {
            assertTrue(e.getMessage(), e.getMessage().contains("responseCode = 401"));
        }
    }

    @Test
    public void test_createConnection_otherExceptionKeepsCause() {
        final RuntimeException failure = new RuntimeException("wrapper", new SocketTimeoutException("Read timed out"));
        try {
            newFailingClient(failure).createConnection();
            fail();
        } catch (final DataStoreException e) {
            assertTrue(e.getMessage(), e.getMessage().contains("Failed to create new connection"));
            assertTrue(e.getMessage(), e.getMessage().contains("java.net.SocketTimeoutException: Read timed out"));
            assertSame(failure, e.getCause());
        }
    }

    @Test
    public void test_describeCause_listsEveryCauseInTheChain() {
        // What the SDK reports for a read timeout: the timeout is the middle link, and the call it
        // cancelled leaves "Socket closed" as the deepest one.
        final SocketTimeoutException timeout = new SocketTimeoutException("timeout");
        timeout.initCause(new SocketException("Socket closed"));
        final BoxSDKError failure = new BoxSDKError("timeout", timeout);
        assertEquals(
                "com.box.sdkgen.box.errors.BoxSDKError: timeout"
                        + " (caused by: java.net.SocketTimeoutException: timeout -> java.net.SocketException: Socket closed)",
                BoxClient.describeCause(failure));
    }

    @Test
    public void test_describeCause_withoutCauseHasNoSuffix() {
        assertEquals("java.lang.IllegalStateException: boom", BoxClient.describeCause(new IllegalStateException("boom")));
    }

    @Test
    public void test_describeCause_survivesACauseCycle() {
        final RuntimeException a = new RuntimeException("a");
        final RuntimeException b = new RuntimeException("b", a);
        a.initCause(b);
        assertEquals("java.lang.RuntimeException: b (caused by: java.lang.RuntimeException: a)", BoxClient.describeCause(b));
    }

    @Test
    public void test_describeCause_isSingleLine() {
        final String text = BoxClient.describeCause(new BoxSDKError("bad json\n{\"huge\": \"body\"}"));
        assertEquals("com.box.sdkgen.box.errors.BoxSDKError: bad json", text);
    }

    // --- init: the first token exchange honours connect_timeout / read_timeout ---

    /**
     * Box's token endpoint accepts the connection and then never answers. The SDK exchanges the
     * JWT for the first access token before it returns the connection, so the configured timeouts
     * have to be on the connection by then; otherwise init() waits without limit. The proxy
     * system properties send the SDK's request for api.box.com to a local socket instead.
     */
    @Test
    public void test_init_firstTokenExchangeHonoursConfiguredTimeouts() throws Exception {
        final Map<String, Object> params = createValidParams();
        params.put("private_key", generatePrivateKeyPem());
        params.put("connect_timeout", "500");
        params.put("read_timeout", "500");
        final BoxClient client = new BoxClient();
        client.setInitParameterMap(params);

        final String oldHost = System.getProperty("https.proxyHost");
        final String oldPort = System.getProperty("https.proxyPort");
        try (ServerSocket proxy = new ServerSocket(0, 50, InetAddress.getLoopbackAddress())) {
            final List<Socket> accepted = new ArrayList<>();
            final Thread acceptor = new Thread(() -> {
                try {
                    while (true) {
                        final Socket socket = proxy.accept();
                        accepted.add(socket);
                        // Let the CONNECT tunnel open, then leave the TLS handshake unanswered.
                        socket.getOutputStream().write("HTTP/1.1 200 Connection established\r\n\r\n".getBytes());
                        socket.getOutputStream().flush();
                    }
                } catch (final Exception e) {
                    // the proxy was closed
                }
            });
            acceptor.setDaemon(true);
            acceptor.start();
            System.setProperty("https.proxyHost", proxy.getInetAddress().getHostAddress());
            System.setProperty("https.proxyPort", String.valueOf(proxy.getLocalPort()));

            final CompletableFuture<Throwable> result = CompletableFuture.supplyAsync(() -> {
                try {
                    client.init();
                    return null;
                } catch (final Throwable t) {
                    return t;
                }
            });
            try {
                final Throwable failure = result.get(20, TimeUnit.SECONDS);
                assertTrue(String.valueOf(failure), failure instanceof DataStoreException);
                assertTrue(failure.getMessage(), failure.getMessage().contains("SocketTimeoutException"));
            } catch (final TimeoutException e) {
                fail("the first token exchange ignored connect_timeout / read_timeout and is still waiting");
            } finally {
                for (final Socket socket : new ArrayList<>(accepted)) {
                    socket.close();
                }
            }
        } finally {
            restoreProperty("https.proxyHost", oldHost);
            restoreProperty("https.proxyPort", oldPort);
        }
    }

    private static void restoreProperty(final String key, final String value) {
        if (value == null) {
            System.clearProperty(key);
        } else {
            System.setProperty(key, value);
        }
    }

    // --- forUser / createConnection: per-user identity isolation ---

    /**
     * A {@link BoxClient} whose {@link #newConnection()} hands out an offline SDK client, so that
     * no JWT token exchange with Box is made. This is the seam the identity wiring - which SDK
     * client each client gets, and whether impersonation survives a rebuild - is observed through
     * without a live tenant.
     */
    static class SeamBoxClient extends BoxClient {
        final List<com.box.sdkgen.client.BoxClient> createdConnections = new ArrayList<>();

        @Override
        protected com.box.sdkgen.client.BoxClient newConnection() {
            auth = auth != null ? auth : new RecordingAuth(false);
            final com.box.sdkgen.client.BoxClient con = super.newConnection();
            createdConnections.add(con);
            return con;
        }
    }

    private static String asUserOf(final com.box.sdkgen.client.BoxClient con) {
        return con.getNetworkSession().getAdditionalHeaders().get("As-User");
    }

    /**
     * Reads another client's {@code maxCachedContentSize}.
     *
     * <p>The field is {@code protected} on {@link AbstractCrawlerClient}, in a different package,
     * and {@code AbstractCrawlerClient} declares only a setter - so neither this test class nor a
     * {@link BoxClient} subclass can read it off an instance typed as {@code BoxClient}. Reading
     * it reflectively keeps the assertion here instead of adding a production accessor that only
     * a test would ever call.</p>
     */
    private static long maxCachedContentSizeOf(final BoxClient client) {
        try {
            final java.lang.reflect.Field field = AbstractCrawlerClient.class.getDeclaredField("maxCachedContentSize");
            field.setAccessible(true);
            return field.getLong(client);
        } catch (final ReflectiveOperationException e) {
            throw new IllegalStateException("Failed to read maxCachedContentSize", e);
        }
    }

    private SeamBoxClient newSeamClient() {
        final SeamBoxClient client = new SeamBoxClient();
        final Map<String, Object> params = new HashMap<>();
        params.put("max_retry_attempts", "7");
        client.setInitParameterMap(params);
        client.baseUrl = "https://app.box.com";
        client.auth = new RecordingAuth(false);
        client.maxRetryCount = 4;
        client.setMaxCachedContentSize(12345L);
        return client;
    }

    @Test
    public void test_forUser_copiesConnectionStateAndImpersonatesOnItsOwnConnection() {
        final SeamBoxClient client = newSeamClient();

        final BoxClient userClient = client.forUser("user-1");

        assertNotSame("each user must get its own client", client, userClient);
        assertSame("the per-user client must share the authentication, so impersonating costs no extra token exchange", client.auth,
                userClient.auth);
        assertEquals("the per-user client must inherit max_retry_count", client.maxRetryCount, userClient.maxRetryCount);
        assertEquals("init() is never called on the per-user client, so maxCachedContentSize must be copied explicitly", 12345L,
                maxCachedContentSizeOf(userClient));
        assertEquals("the per-user client must remember whom it impersonates", "user-1", userClient.impersonatedUserId);

        assertEquals("forUser must open a connection of its own", 1, client.createdConnections.size());
        assertNotSame("the per-user connection must not be the shared one", client.connection, userClient.connection);
        assertEquals("the per-user connection must be impersonating that user", "user-1", asUserOf(userClient.connection));
        assertSame("the shared connection settings must reach the per-user connection too", client.networkSession,
                userClient.networkSession);
        assertSame(client.networkSession.getNetworkClient(), userClient.connection.getNetworkSession().getNetworkClient());
        assertEquals(8, ((BoxRetryStrategy) userClient.connection.getNetworkSession().getRetryStrategy()).getMaxAttempts());
    }

    @Test
    public void test_createConnection_rebuildReAppliesImpersonation() {
        // The 401 retry loop rebuilds the connection mid-crawl. If the rebuild dropped the
        // As-User header, every request after it would silently run as the enterprise service
        // account - a per-user crawl indexing files under the wrong identity.
        final SeamBoxClient userClient = newSeamClient();
        userClient.impersonatedUserId = "user-1";

        userClient.createConnection();

        assertEquals(1, userClient.createdConnections.size());
        assertEquals("a rebuilt connection must re-apply the impersonation", "user-1", asUserOf(userClient.connection));
        assertNull("a per-user client must not schedule its own token refresh task", userClient.refreshTokenTask);
    }

    @Test
    public void test_createConnection_serviceAccountIsNotImpersonated() {
        // The complement: the service-account client must stay itself.
        final SeamBoxClient client = newSeamClient();

        client.createConnection();

        try {
            assertEquals(1, client.createdConnections.size());
            assertNull("the service-account connection must never be impersonated", asUserOf(client.connection));
            assertNotNull("the service-account client keeps the belt-and-braces refresh timer", client.refreshTokenTask);
        } finally {
            client.close();
        }
    }

    /** An encrypted private key that the SDK can sign the JWT with. */
    private String generatePrivateKeyPem() throws Exception {
        final StringWriter pem = new StringWriter();
        final KeyPairGenerator generator = KeyPairGenerator.getInstance("RSA");
        generator.initialize(2048);
        try (JcaPEMWriter writer = new JcaPEMWriter(pem)) {
            writer.writeObject(new JcaPKCS8Generator(generator.generateKeyPair().getPrivate(),
                    new JceOpenSSLPKCS8EncryptorBuilder(PKCS8Generator.AES_256_CBC).setPasssword("test_passphrase".toCharArray())
                            .setProvider(new BouncyCastleProvider())
                            .build()));
        }
        return pem.toString();
    }

    /**
     * A failed request is printed with its body, and the stack trace ends up in the crawler log and
     * in the failure URL. The JWT that asks for a token must not be part of it.
     */
    @Test
    public void test_init_rejectedTokenRequestDoesNotPrintTheAssertion() throws Exception {
        final List<String> requestBodies = new ArrayList<>();
        final Map<String, Object> params = createValidParams();
        params.put("private_key", generatePrivateKeyPem());
        final BoxClient client = new BoxClient() {
            @Override
            protected NetworkSession newNetworkSession() {
                final NetworkSession session = super.newNetworkSession();
                final OkHttpClient rejecting = httpClientOf(session).newBuilder().addInterceptor(chain -> {
                    final Buffer body = new Buffer();
                    chain.request().body().writeTo(body);
                    requestBodies.add(body.readUtf8());
                    return new okhttp3.Response.Builder().request(chain.request())
                            .protocol(Protocol.HTTP_1_1)
                            .code(400)
                            .message("Bad Request")
                            .body(ResponseBody.create("{\"error\":\"invalid_grant\"}", MediaType.get("application/json")))
                            .build();
                }).build();
                return session.withNetworkClient(new BoxNetworkClient(rejecting));
            }
        };
        client.setInitParameterMap(params);

        final DataStoreException failure = Assertions.assertThrows(DataStoreException.class, client::init);

        final String assertion = requestBodies.get(0).replaceAll(".*(^|&)assertion=([^&]+).*", "$2");
        assertTrue(assertion, assertion.startsWith("ey"));
        final StringWriter trace = new StringWriter();
        failure.printStackTrace(new PrintWriter(trace));
        // the request is printed, so its parameters have to be masked one by one
        assertTrue(trace.toString(), trace.toString().contains("grant_type="));
        assertFalse(trace.toString(), trace.toString().contains(assertion));
    }

    private static final String SIGNED_URL = "https://dl.boxcloud.com/d/1/signed-path/download?sig=signed-query";

    /** A brace is not allowed in a URI, so this location cannot be parsed. */
    private static final String UNPARSABLE_URL = "https://dl.boxcloud.com/d/1/signed-path/{download}?sig=signed-query";

    /**
     * A client whose content requests are redirected to the given location, where the download host
     * answers with the given status and no body.
     */
    private BoxClient redirectingClient(final String location, final int downloadStatus) throws Exception {
        return answeringClient(302, location, downloadStatus);
    }

    private BoxClient answeringClient(final int apiStatus, final String location, final int downloadStatus) throws Exception {
        final Map<String, Object> params = createValidParams();
        params.put("max_retry_attempts", "0");
        params.put("private_key", generatePrivateKeyPem());
        final BoxClient client = new BoxClient() {
            @Override
            protected NetworkSession newNetworkSession() {
                final NetworkSession session = super.newNetworkSession();
                final OkHttpClient fake = httpClientOf(session).newBuilder().addInterceptor(chain -> {
                    final String url = chain.request().url().toString();
                    final okhttp3.Response.Builder response =
                            new okhttp3.Response.Builder().request(chain.request()).protocol(Protocol.HTTP_1_1).message("fake");
                    final MediaType json = MediaType.get("application/json");
                    if (url.endsWith("/oauth2/token")) {
                        return response.code(200).body(ResponseBody.create("{\"access_token\":\"t\",\"expires_in\":3600}", json)).build();
                    }
                    if (url.startsWith("https://api.box.com/")) {
                        if (location != null) {
                            response.header("Location", location);
                        }
                        return response.code(apiStatus).body(ResponseBody.create("", json)).build();
                    }
                    return response.code(downloadStatus).body(ResponseBody.create("{}", json)).build();
                }).build();
                return session.withNetworkClient(new BoxNetworkClient(fake));
            }
        };
        client.setInitParameterMap(params);
        client.init();
        return client;
    }

    private String printed(final Throwable failure) {
        final StringWriter trace = new StringWriter();
        failure.printStackTrace(new PrintWriter(trace));
        assertFalse(trace.toString(), trace.toString().contains("signed-path"));
        assertFalse(trace.toString(), trace.toString().contains("signed-query"));
        return trace.toString();
    }

    /**
     * A download is redirected to a signed URL that hands the content to whoever has it, so a failed
     * download must not print it.
     */
    @Test
    public void test_getFileInputStream_failedDownloadDoesNotPrintTheSignedUrl() throws Exception {
        final BoxClient client = redirectingClient(SIGNED_URL, 403);
        try {
            final CrawlingAccessException failure =
                    Assertions.assertThrows(CrawlingAccessException.class, () -> client.getFileInputStream(new BoxFile(client, "123")));

            final String trace = printed(failure);
            assertTrue(trace, trace.contains("https://dl.boxcloud.com/"));
            // still the API error, with its status, for the failure URL
            assertEquals(403, ((BoxAPIError) failure.getCause()).getResponseInfo().getStatusCode());
        } finally {
            client.close();
        }
    }

    /** The SDK reports a redirect that leads nowhere with the URL that answered it. */
    @Test
    public void test_getFileInputStream_redirectWithoutLocationDoesNotPrintTheSignedUrl() throws Exception {
        final BoxClient client = redirectingClient(SIGNED_URL, 302);
        try {
            final CrawlingAccessException failure =
                    Assertions.assertThrows(CrawlingAccessException.class, () -> client.getFileInputStream(new BoxFile(client, "123")));

            final String trace = printed(failure);
            assertTrue(trace, trace.contains("missing Location header for https://dl.boxcloud.com/"));
        } finally {
            client.close();
        }
    }

    @Test
    public void test_getFileInputStream_unparsableRedirectDoesNotPrintTheSignedUrl() throws Exception {
        final BoxClient client = redirectingClient(UNPARSABLE_URL, 200);
        try {
            final CrawlingAccessException failure =
                    Assertions.assertThrows(CrawlingAccessException.class, () -> client.getFileInputStream(new BoxFile(client, "123")));

            final String trace = printed(failure);
            assertTrue(trace, trace.contains("Illegal character in path at index"));
        } finally {
            client.close();
        }
    }

    /** Box answers 202 without a Location while it prepares the content. */
    @Test
    public void test_getDownloadURL_contentNotAvailableYetMaySucceedLater() throws Exception {
        final BoxClient client = answeringClient(202, null, 200);
        try {
            final CrawlingAccessException failure =
                    Assertions.assertThrows(CrawlingAccessException.class, () -> client.getDownloadURL("123"));

            assertTrue(failure.getMessage(), failure.getMessage().contains("not available yet"));
            assertTrue(BoxDataStore.isTransientFailure(failure));
        } finally {
            client.close();
        }
    }

    @Test
    public void test_getDownloadURL_unparsableUrlIsNotPrinted() throws Exception {
        final BoxClient client = redirectingClient(UNPARSABLE_URL, 200);
        try {
            final CrawlingAccessException failure =
                    Assertions.assertThrows(CrawlingAccessException.class, () -> client.getDownloadURL("123"));

            final String trace = printed(failure);
            assertTrue(trace, trace.contains("Invalid download URL of 123: Illegal character in path at index"));
        } finally {
            client.close();
        }
    }

    @Test
    public void test_getDownloadURL_relativeUrlIsReportedWithoutIt() throws Exception {
        final BoxClient client = redirectingClient("/d/1/signed-path?sig=signed-query", 200);
        try {
            final CrawlingAccessException failure =
                    Assertions.assertThrows(CrawlingAccessException.class, () -> client.getDownloadURL("123"));

            final String trace = printed(failure);
            assertTrue(trace, trace.contains("Invalid download URL of 123: URI is not absolute"));
        } finally {
            client.close();
        }
    }

    /** A URL with no path and an upper-case scheme is still a signed URL. */
    @Test
    public void test_getFileInputStream_redirectWithoutLocationFromUrlWithoutPath() throws Exception {
        final BoxClient client = redirectingClient("HTTPS://dl.boxcloud.com?sig=signed-query", 302);
        try {
            final CrawlingAccessException failure =
                    Assertions.assertThrows(CrawlingAccessException.class, () -> client.getFileInputStream(new BoxFile(client, "123")));

            final String trace = printed(failure);
            assertTrue(trace, trace.contains("missing Location header for HTTPS://dl.boxcloud.com/..."));
        } finally {
            client.close();
        }
    }

    /**
     * Creates a map with valid (but dummy) parameters for testing.
     * These values won't establish a real connection but are sufficient for parameter validation tests.
     */
    private Map<String, Object> createValidParams() {
        final Map<String, Object> params = new HashMap<>();
        params.put("client_id", "test_client_id");
        params.put("client_secret", "test_client_secret");
        params.put("public_key_id", "test_public_key_id");
        params.put("private_key", "-----BEGIN ENCRYPTED PRIVATE KEY-----\ntest_key\n-----END ENCRYPTED PRIVATE KEY-----");
        params.put("passphrase", "test_passphrase");
        params.put("enterprise_id", "test_enterprise_id");
        return params;
    }

}
