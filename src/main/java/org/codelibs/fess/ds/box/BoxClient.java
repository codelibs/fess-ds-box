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

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.MalformedURLException;
import java.net.Proxy;
import java.net.URI;
import java.net.URISyntaxException;
import java.net.URL;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.function.Function;

import org.apache.commons.io.output.DeferredFileOutputStream;
import org.apache.commons.lang3.SystemUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.codelibs.core.exception.InterruptedRuntimeException;
import org.codelibs.core.lang.StringUtil;
import org.codelibs.core.timer.TimeoutManager;
import org.codelibs.core.timer.TimeoutTask;
import org.codelibs.fess.crawler.client.AbstractCrawlerClient;
import org.codelibs.fess.crawler.exception.CrawlingAccessException;
import org.codelibs.fess.crawler.util.TemporaryFileInputStream;
import org.codelibs.fess.ds.box.model.BoxCollaboration;
import org.codelibs.fess.ds.box.model.BoxFile;
import org.codelibs.fess.ds.box.model.BoxFolder;
import org.codelibs.fess.ds.box.model.BoxItem;
import org.codelibs.fess.ds.box.model.BoxUser;
import org.codelibs.fess.exception.DataStoreException;

import com.box.sdkgen.box.errors.BoxAPIError;
import com.box.sdkgen.box.errors.BoxSDKError;
import com.box.sdkgen.box.errors.RequestInfo;
import com.box.sdkgen.box.jwtauth.BoxJWTAuth;
import com.box.sdkgen.box.jwtauth.JWTConfig;
import com.box.sdkgen.box.tokenstorage.TokenStorage;
import com.box.sdkgen.internal.logging.DataSanitizer;
import com.box.sdkgen.managers.files.GetFileByIdQueryParams;
import com.box.sdkgen.managers.folders.GetFolderByIdQueryParams;
import com.box.sdkgen.managers.folders.GetFolderItemsQueryParams;
import com.box.sdkgen.managers.listcollaborations.GetFileCollaborationsQueryParams;
import com.box.sdkgen.managers.users.GetUsersQueryParams;
import com.box.sdkgen.networking.auth.Authentication;
import com.box.sdkgen.networking.boxnetworkclient.BoxNetworkClient;
import com.box.sdkgen.networking.fetchoptions.FetchOptions;
import com.box.sdkgen.networking.fetchresponse.FetchResponse;
import com.box.sdkgen.networking.network.NetworkSession;
import com.box.sdkgen.networking.retries.BoxRetryStrategy;
import com.box.sdkgen.schemas.accesstoken.AccessToken;
import com.fasterxml.jackson.databind.JsonNode;

import okhttp3.Credentials;
import okhttp3.HttpUrl;
import okhttp3.OkHttpClient;

/**
 * A client for accessing Box resources.
 * It extends {@link AbstractCrawlerClient} and implements {@link AutoCloseable} for resource management.
 */
public class BoxClient extends AbstractCrawlerClient implements AutoCloseable {

    /**
     * Default constructor.
     */
    public BoxClient() {
        super();
    }

    private static final Logger logger = LogManager.getLogger(BoxClient.class);

    /** Default interval in seconds for refreshing the access token. */
    protected static final String DEFAULT_REFRESH_TOKEN_INTERVAL = "3540";

    /** Parameter key for the base URL of the Box API. */
    protected static final String BASE_URL = "base_url";
    /** Parameter key for the client ID. */
    protected static final String CLIENT_ID_PARAM = "client_id";
    /** Parameter key for the client secret. */
    protected static final String CLIENT_SECRET_PARAM = "client_secret";
    /** Parameter key for the public key ID. */
    protected static final String PUBLIC_KEY_ID_PARAM = "public_key_id";
    /** Parameter key for the private key. */
    protected static final String PRIVATE_KEY_PARAM = "private_key";
    /** Parameter key for the passphrase for the private key. */
    protected static final String PASSPHRASE_PARAM = "passphrase";
    /** Parameter key for the enterprise ID. */
    protected static final String ENTERPRISE_ID_PARAM = "enterprise_id";
    /**
     * Parameter key for the maximum number of retries for API calls.
     *
     * <p>This is a different layer from {@link #MAX_RETRY_ATTEMPTS}: this one is a
     * plugin-level loop in {@link #getFiles} that retries only {@code 401} responses by
     * rebuilding the connection. It does not supersede {@link #MAX_RETRY_ATTEMPTS}, which
     * drives the Box SDK's own retry of {@code 429} and {@code >= 500}
     * responses, with jittered exponential backoff that honours {@code Retry-After}.</p>
     */
    protected static final String MAX_RETRY_COUNT = "max_retry_count";

    /** Parameter key for the proxy host. */
    protected static final String PROXY_HOST = "proxy_host";
    /** Parameter key for the proxy port. */
    protected static final String PROXY_PORT = "proxy_port";
    /** Parameter key for the proxy user name. */
    protected static final String PROXY_USERNAME = "proxy_username";
    /** Parameter key for the proxy password. */
    protected static final String PROXY_PASSWORD = "proxy_password";
    /** Parameter key for the refresh token interval. */
    protected static final String REFRESH_TOKEN_INTERVAL_PARAM = "refresh_token_interval";

    /** Parameter key for the connection timeout in milliseconds. */
    protected static final String CONNECT_TIMEOUT = "connect_timeout";
    /** Parameter key for the read timeout in milliseconds. */
    protected static final String READ_TIMEOUT = "read_timeout";
    /**
     * Parameter key for the SDK's retry count for 429 and 5xx responses.
     *
     * <p>This is a different layer from {@link #MAX_RETRY_COUNT}: this one drives
     * the Box SDK's own retry of {@code 429} and {@code >= 500} responses,
     * with jittered exponential backoff that honours {@code Retry-After}. It does not
     * supersede {@link #MAX_RETRY_COUNT}, which is a plugin-level loop in {@link #getFiles}
     * that retries only {@code 401} by rebuilding the connection.</p>
     */
    protected static final String MAX_RETRY_ATTEMPTS = "max_retry_attempts";

    /** The message of the SDK when the answer to a download URL request has no {@code Location} header. */
    private static final String NO_LOCATION_MESSAGE = "No location header in response";

    /** Set when {@link #getFiles} gives up on an item. */
    private volatile boolean itemsSkipped;

    /** Constant for the 'file' item type in Box. */
    protected static final String ITEM_TYPE_FILE = "file";
    /** Constant for the 'folder' item type in Box. */
    protected static final String ITEM_TYPE_FOLDER = "folder";

    /** The number of entries requested per page of a listing. */
    protected static final long PAGE_SIZE = 1000L;

    /** Milliseconds before its expiry at which an access token is replaced. */
    protected static final long TOKEN_EXPIRY_MARGIN = 60_000L;

    /**
     * Milliseconds to wait between two attempts of the {@code 401} retry loop in
     * {@link #getFiles}.
     *
     * <p>Each attempt rebuilds the connection, which performs a JWT token exchange, so running
     * {@link #MAX_RETRY_COUNT} attempts back to back would spend up to that many token exchanges
     * on a single item.</p>
     */
    protected static final long RETRY_INTERVAL = 1000L;

    /** The base URL for the Box application. */
    protected String baseUrl;

    /** The SDK client every request goes through; it impersonates {@link #impersonatedUserId} if set. */
    protected com.box.sdkgen.client.BoxClient connection;

    /** The scheduled task for refreshing the access token. */
    protected TimeoutTask refreshTokenTask;

    /**
     * The authentication shared by this client and the ones handed out by {@link #forUser(String)},
     * so that they use one access token.
     */
    protected Authentication auth;

    /** The proxy, timeout and retry settings, shared like {@link #auth}. */
    protected NetworkSession networkSession;

    /** The maximum number of times to retry a failed API call. */
    protected int maxRetryCount;

    /**
     * The id of the user this client impersonates, or null for the enterprise service
     * account. Set once by {@link #forUser(String)} and re-applied by {@link #createConnection()}
     * whenever that method rebuilds the connection, so a mid-crawl reconnect (e.g. after a 401)
     * does not silently fall back to the service account identity.
     */
    protected String impersonatedUserId;

    @Override
    public synchronized void init() {
        if (baseUrl != null) {
            return;
        }

        if (logger.isDebugEnabled()) {
            logger.debug("Initializing BoxClient...");
        }
        this.baseUrl = getInitParameter(BASE_URL, "https://app.box.com");
        super.init();

        final String clientId = getInitParameter(CLIENT_ID_PARAM, StringUtil.EMPTY);
        final String clientSecret = getInitParameter(CLIENT_SECRET_PARAM, StringUtil.EMPTY);
        final String publicKeyId = getInitParameter(PUBLIC_KEY_ID_PARAM, StringUtil.EMPTY);
        final String privateKey = getInitParameter(PRIVATE_KEY_PARAM, StringUtil.EMPTY).replace("\\n", "\n");
        final String passphrase = getInitParameter(PASSPHRASE_PARAM, StringUtil.EMPTY);
        final String enterpriseId = getInitParameter(ENTERPRISE_ID_PARAM, StringUtil.EMPTY);

        if (clientId.isEmpty() || clientSecret.isEmpty() || publicKeyId.isEmpty() || privateKey.isEmpty() || passphrase.isEmpty()
                || enterpriseId.isEmpty()) {
            throw new DataStoreException("Parameter '" + CLIENT_ID_PARAM + "', '" + CLIENT_SECRET_PARAM + "', '" + PUBLIC_KEY_ID_PARAM
                    + "', '" + PRIVATE_KEY_PARAM + "', '" + PASSPHRASE_PARAM + "', '" + ENTERPRISE_ID_PARAM + "' is required.");
        }

        // RS256, the SDK's default signing algorithm
        auth = new BoxJWTAuth(new JWTConfig.Builder(clientId, clientSecret, publicKeyId, privateKey, passphrase).enterpriseId(enterpriseId)
                .tokenStorage(new ExpiringTokenStorage())
                .build());

        maxRetryCount = getInitParameter(MAX_RETRY_COUNT, 10, Integer.class);

        createConnection();
    }

    /**
     * Creates and configures a new Box API connection.
     * This method handles proxy settings and, for the primary (non-impersonating) client
     * only, schedules a task to refresh the access token periodically.
     */
    protected void createConnection() {
        if (logger.isDebugEnabled()) {
            logger.debug("creating Box Connection");
        }

        if (refreshTokenTask != null) {
            refreshTokenTask.cancel();
        }

        try {
            com.box.sdkgen.client.BoxClient con = newConnection();
            if (connection == null) {
                authenticate(con);
            } else {
                // a rebuild: Box rejected a request made with the current token, so replace it
                con.getAuth().refreshToken(con.getNetworkSession());
            }
            if (impersonatedUserId != null) {
                // This client is one forUser() handed out. A rebuild (e.g. the 401 retry in
                // getFiles()) must keep impersonating the same user - otherwise every request
                // issued after the rebuild silently runs as the enterprise service account.
                con = con.withAsUserHeader(impersonatedUserId);
            }
            connection = con;
            if (logger.isDebugEnabled()) {
                logger.debug("connected");
            }
        } catch (final BoxAPIError e) {
            throw new DataStoreException(
                    "Failed to create new connection. Box API Error : responseCode = " + e.getResponseInfo().getStatusCode()
                            + ", response = " + e.getResponseInfo().getRawBody() + ", cause = " + describeCause(e),
                    e);
        } catch (final Exception e) {
            throw new DataStoreException("Failed to create new connection. cause = " + describeCause(e), e);
        }

        if (impersonatedUserId == null) {
            // Per-user clients are deliberately never closed - they share one token, so
            // revoking per user would break every other concurrently crawling user - and this
            // task is a `permanent` TimeoutManager registration that only close() cancels. If
            // every per-user client scheduled one, every 401-triggered reconnect would leak a
            // timer refreshing a dead crawl's connection forever. It is unnecessary there anyway:
            // every client shares the same authentication, and ExpiringTokenStorage has an expired
            // token replaced the next time it is used. This belt-and-braces timer stays only for
            // the single primary client that init() creates.
            refreshTokenTask = TimeoutManager.getInstance().addTimeoutTarget(() -> {
                if (connection != null) {
                    logger.info("Refreshing a current access token.");
                    try {
                        connection.getAuth().refreshToken(connection.getNetworkSession());
                    } catch (final Exception e) {
                        logger.warn("Failed to refresh an access token.", e);
                    }
                }
            }, Integer.parseInt(getInitParameter(REFRESH_TOKEN_INTERVAL_PARAM, DEFAULT_REFRESH_TOKEN_INTERVAL)), true);
        }
    }

    /**
     * Describes an exception for a log message: its class and message, followed by every cause in
     * its chain. A timeout, a connection reset or an unparsable response is reported by the Box SDK
     * with no response code and no response body, so without this the message would not say what
     * went wrong. The whole chain is listed, not only the deepest cause, because that one can hide
     * the reason: a read timeout reaches the SDK as a {@link java.net.SocketTimeoutException}, whose
     * own cause is a {@code SocketException: Socket closed} left by the cancelled call.
     *
     * @param e the exception to describe
     * @return a single-line description
     */
    protected static String describeCause(final Throwable e) {
        final Set<Throwable> seen = new HashSet<>();
        seen.add(e);
        final StringBuilder buf = new StringBuilder(describeOne(e));
        boolean first = true;
        for (Throwable cause = e.getCause(); cause != null && seen.add(cause); cause = cause.getCause()) {
            buf.append(first ? " (caused by: " : " -> ").append(describeOne(cause));
            first = false;
        }
        if (!first) {
            buf.append(')');
        }
        return buf.toString();
    }

    private static String describeOne(final Throwable e) {
        return e.getClass().getName() + ": " + firstLine(e.getMessage());
    }

    private static String firstLine(final String message) {
        if (message == null) {
            return "null";
        }
        final int pos = message.indexOf('\n');
        return pos < 0 ? message : message.substring(0, pos);
    }

    /**
     * Creates a new, not yet authenticated SDK client for this client's app.
     *
     * <p>The single place {@link #createConnection()} and {@link #forUser(String)} both go through,
     * so that the identity wiring built on top of it - {@link #authenticate} and the As-User header
     * with its re-application after a rebuild - can be exercised without a live tenant.</p>
     *
     * @return a new SDK client for the enterprise service account
     */
    protected com.box.sdkgen.client.BoxClient newConnection() {
        if (networkSession == null) {
            networkSession = newNetworkSession();
        }
        return new com.box.sdkgen.client.BoxClient.Builder(auth).networkSession(networkSession).build();
    }

    /**
     * Obtains the access token of a new SDK client: the stored one, or a new JWT exchange when
     * there is none.
     *
     * @param con the client returned by {@link #newConnection()}
     */
    protected void authenticate(final com.box.sdkgen.client.BoxClient con) {
        con.getAuth().retrieveToken(con.getNetworkSession());
    }

    /**
     * Creates the network settings every request is made with: proxy, connect/read timeouts and
     * the SDK's own retry count. They are part of the SDK client from the start, so that the first
     * token exchange honours them too.
     *
     * @return the network session
     */
    protected NetworkSession newNetworkSession() {
        // the SDK's own HTTP client, with its TLS and redirect defaults
        final OkHttpClient.Builder builder = ((BoxNetworkClient) new NetworkSession().getNetworkClient()).getHttpClient().newBuilder();

        final String proxyHost = getInitParameter(PROXY_HOST, StringUtil.EMPTY);
        final String proxyPort = getInitParameter(PROXY_PORT, StringUtil.EMPTY);
        if (StringUtil.isNotBlank(proxyHost) && StringUtil.isNotBlank(proxyPort)) {
            if (logger.isDebugEnabled()) {
                logger.debug("proxy: {}:{}", proxyHost, proxyPort);
            }
            builder.proxy(new Proxy(Proxy.Type.HTTP, new InetSocketAddress(proxyHost, Integer.parseInt(proxyPort))));

            final String proxyUsername = getInitParameter(PROXY_USERNAME, StringUtil.EMPTY);
            final String proxyPassword = getInitParameter(PROXY_PASSWORD, StringUtil.EMPTY);
            if (StringUtil.isNotBlank(proxyUsername) && StringUtil.isNotBlank(proxyPassword)) {
                final String credential = Credentials.basic(proxyUsername, proxyPassword);
                // null once the proxy has rejected the credentials, instead of sending them again
                builder.proxyAuthenticator((route, response) -> response.request().header("Proxy-Authorization") != null ? null
                        : response.request().newBuilder().header("Proxy-Authorization", credential).build());
            }
        }

        // 0 means no timeout, as it did with the old SDK, whose defaults were unlimited
        builder.connectTimeout(Math.max(0, getInitParameter(CONNECT_TIMEOUT, 0, Integer.class)), TimeUnit.MILLISECONDS);
        builder.readTimeout(Math.max(0, getInitParameter(READ_TIMEOUT, 0, Integer.class)), TimeUnit.MILLISECONDS);

        // a failed request is printed with its parameters, and the SDK does not mask the signed JWT of a token request
        final DataSanitizer dataSanitizer = new DataSanitizer();
        dataSanitizer.keysToSanitize.put("assertion", StringUtil.EMPTY);

        return new NetworkSession.Builder().networkClient(new BoxNetworkClient(builder.build()))
                .retryStrategy(new ApiRetryStrategy(getInitParameter(MAX_RETRY_ATTEMPTS, 5, Integer.class)))
                .dataSanitizer(dataSanitizer)
                .build();
    }

    /**
     * Gets an initialization parameter as a String.
     * @param key the parameter key
     * @param defaultValue the default value if the parameter is not found
     * @return the parameter value
     */
    protected String getInitParameter(final String key, final String defaultValue) {
        return getInitParameter(key, defaultValue, String.class);
    }

    /**
     * Closes the Box client, revoking the current access token and stopping the refresh task.
     *
     * <p>A failed revoke is logged and swallowed. {@code storeData} wraps this client in
     * try-with-resources, so letting the revoke propagate would fail the whole crawl at the very
     * end of an otherwise successful run, after every document had already been indexed.</p>
     */
    @Override
    public void close() {
        if (refreshTokenTask != null) {
            refreshTokenTask.cancel();
        }
        if (connection != null) {
            try {
                connection.getAuth().revokeToken(connection.getNetworkSession());
            } catch (final Exception e) {
                logger.warn("Failed to revoke an access token.", e);
            }
        }
    }

    /**
     * Returns the base URL of the Box application.
     * @return the base URL
     */
    public String getBaseUrl() {
        return baseUrl;
    }

    /**
     * Retrieves all enterprise users, optionally filtering by a term.
     * @param filterTerm the term to filter users by (can be null)
     * @param consumer a consumer to process each user info
     */
    public void getUsers(final String filterTerm, final Consumer<BoxUser.Info> consumer) {
        long offset = 0;
        while (true) {
            final GetUsersQueryParams.Builder params = new GetUsersQueryParams.Builder().offset(offset).limit(PAGE_SIZE);
            if (filterTerm != null) {
                params.filterTerm(filterTerm);
            }
            final JsonNode page = connection.getUsers().getUsers(params.build()).getRawData();
            page.path("entries").forEach(entry -> consumer.accept(new BoxUser.Info(entry)));
            if (!page.hasNonNull("offset") || page.get("offset").asLong() + PAGE_SIZE >= page.path("total_count").asLong()) {
                return;
            }
            offset = page.get("offset").asLong() + PAGE_SIZE;
        }
    }

    /**
     * Gets the root folder for the current user.
     * @return the root folder
     */
    public BoxFolder getRootFolder() {
        return getFolder("0");
    }

    /**
     * Gets a specific folder by its ID.
     * @param folderId the ID of the folder
     * @return the folder object
     */
    public BoxFolder getFolder(final String folderId) {
        return new BoxFolder(this, folderId);
    }

    /**
     * Requests a file's metadata.
     *
     * @param fileId the ID of the file
     * @param fields the fields to request
     * @return the response JSON
     */
    public JsonNode getFileJson(final String fileId, final String... fields) {
        final GetFileByIdQueryParams.Builder params = new GetFileByIdQueryParams.Builder();
        if (fields.length > 0) {
            params.fields(Arrays.asList(fields));
        }
        return connection.getFiles().getFileById(fileId, params.build()).getRawData();
    }

    /**
     * Requests a folder's metadata.
     *
     * @param folderId the ID of the folder
     * @param fields the fields to request
     * @return the response JSON
     */
    public JsonNode getFolderJson(final String folderId, final String... fields) {
        final GetFolderByIdQueryParams.Builder params = new GetFolderByIdQueryParams.Builder();
        if (fields.length > 0) {
            params.fields(Arrays.asList(fields));
        }
        return connection.getFolders().getFolderById(folderId, params.build()).getRawData();
    }

    /**
     * Lists the items directly in a folder, requesting each page when the iteration reaches it.
     *
     * @param folderId the ID of the folder
     * @param fields the fields to request, or none for Box's default set
     * @return the items
     */
    public Iterable<BoxItem.Info> getFolderItems(final String folderId, final String... fields) {
        return () -> new PagedIterator<>(marker -> {
            final GetFolderItemsQueryParams.Builder params = new GetFolderItemsQueryParams.Builder().usemarker(true).limit(PAGE_SIZE);
            if (fields.length > 0) {
                params.fields(Arrays.asList(fields));
            }
            if (marker != null) {
                params.marker(marker);
            }
            return connection.getFolders().getFolderItems(folderId, params.build()).getRawData();
        }, this::toItemInfo);
    }

    private BoxItem.Info toItemInfo(final JsonNode entry) {
        final String id = entry.path("id").asText();
        return switch (entry.path("type").asText()) {
        case ITEM_TYPE_FILE -> new BoxFile(this, id).new Info(entry);
        case ITEM_TYPE_FOLDER -> new BoxFolder(this, id).new Info(entry);
        default -> new BoxItem(this, id).new Info(entry);
        };
    }

    /**
     * Gets the collaborations of a folder.
     *
     * @param folderId the ID of the folder
     * @return the folder's collaborations
     */
    public Collection<BoxCollaboration.Info> getFolderCollaborations(final String folderId) {
        final List<BoxCollaboration.Info> collaborations = new ArrayList<>();
        connection.getListCollaborations()
                .getFolderCollaborations(folderId)
                .getRawData()
                .path("entries")
                .forEach(entry -> collaborations.add(new BoxCollaboration.Info(entry)));
        return collaborations;
    }

    /**
     * Gets the collaborations of a file.
     *
     * @param fileId the ID of the file
     * @return the file's collaborations
     */
    public List<BoxCollaboration.Info> getFileCollaborations(final String fileId) {
        final List<BoxCollaboration.Info> collaborations = new ArrayList<>();
        new PagedIterator<>(marker -> {
            final GetFileCollaborationsQueryParams.Builder params = new GetFileCollaborationsQueryParams.Builder().limit(PAGE_SIZE);
            if (marker != null) {
                params.marker(marker);
            }
            return connection.getListCollaborations().getFileCollaborations(fileId, params.build()).getRawData();
        }, BoxCollaboration.Info::new).forEachRemaining(collaborations::add);
        return collaborations;
    }

    /**
     * Requests a URL a file's content can be downloaded from.
     *
     * @param fileId the ID of the file
     * @return the download URL
     */
    public URL getDownloadURL(final String fileId) {
        final String url;
        try {
            url = connection.getDownloads().getDownloadFileUrl(fileId);
        } catch (final BoxSDKError e) {
            if (NO_LOCATION_MESSAGE.equals(e.getMessage())) {
                // 202 Accepted after the SDK's retries: not available yet, as in download()
                throw new CrawlingAccessException("The content of " + fileId + " is not available yet.", new IOException(e.getMessage()));
            }
            throw e;
        }
        try {
            return URI.create(url).toURL();
        } catch (final IllegalArgumentException | MalformedURLException e) {
            // the exception quotes the signed URL, so it is not kept as the cause
            throw new CrawlingAccessException("Invalid download URL of " + fileId + ": " + rejectionReason(e, e.getMessage()));
        }
    }

    /**
     * Downloads a file's content.
     *
     * @param fileId the ID of the file
     * @param output where to write the content
     * @throws IOException if the content cannot be transferred
     */
    public void download(final String fileId, final OutputStream output) throws IOException {
        try (InputStream in = connection.getDownloads().downloadFile(fileId)) {
            if (in == null) {
                // 202 Accepted: Box is not ready to serve the content
                throw new IOException("The content of " + fileId + " is not available yet.");
            }
            in.transferTo(output);
        } catch (final BoxAPIError e) {
            throw withRedactedUrl(e);
        } catch (final BoxSDKError e) {
            if (e.getCause() != null) {
                // e.g. a network error, whose message and causes do not carry the URL
                throw e;
            }
            // e.g. "Redirect response missing Location header for <URL>"
            throw withMessage(e.getMessage().replaceFirst("(://[^/?#]+).*", "$1/..."), e);
        } catch (final IllegalArgumentException e) {
            // a redirect to a URL that cannot be parsed: the message and the cause quote it
            throw withMessage("Box's response could not be used: " + rejectionReason(e, e.getClass().getName()), e);
        }
    }

    /**
     * A download is redirected to a signed URL that hands the content to whoever has it, and a failed
     * request is printed with its URL. Keeps the status and the response, but only the host of the URL.
     */
    private static BoxAPIError withRedactedUrl(final BoxAPIError e) {
        final RequestInfo request = e.getRequestInfo();
        final BoxAPIError redacted = new BoxAPIError(e.getMessage(),
                new RequestInfo(request.getMethod(), HttpUrl.get(request.getUrl()).redact(), Map.of(), Map.of()), e.getResponseInfo());
        redacted.setStackTrace(e.getStackTrace());
        return redacted;
    }

    /**
     * Why {@link URI#create(String)} rejected a URL, without quoting it as the exception's message
     * does. Returns the given description for any other failure.
     */
    private static String rejectionReason(final Exception e, final String otherwise) {
        return e.getCause() instanceof final URISyntaxException cause ? cause.getReason() + " at index " + cause.getIndex() : otherwise;
    }

    /** Replaces the message and drops the causes of a failure, keeping where it happened. */
    private static BoxSDKError withMessage(final String message, final RuntimeException e) {
        final BoxSDKError error = new BoxSDKError(message);
        error.setStackTrace(e.getStackTrace());
        return error;
    }

    /**
     * Recursively retrieves all files within a given folder and passes them to a consumer.
     * Folders are still traversed, but never surfaced - equivalent to calling
     * {@link #getFiles(BoxFolder, String[], Consumer, Consumer)} with a null folder consumer.
     *
     * @param folder the folder to start from
     * @param fields the fields to retrieve for each item
     * @param fileConsumer a consumer to process each file
     */
    public void getFiles(final BoxFolder folder, final String[] fields, final Consumer<BoxFile> fileConsumer) {
        getFiles(folder, fields, fileConsumer, null);
    }

    /**
     * Recursively retrieves all files - and, if {@code folderConsumer} is non-null, all
     * descendant folders - within a given folder and passes them to the corresponding consumer.
     *
     * <p>A folder is always traversed regardless of {@code folderConsumer}, since files inside
     * it must still be reached. Passing {@code null} only stops the folder itself from being
     * surfaced to the caller; it costs nothing beyond the one null check per folder, since no
     * extra Box API call is made for it.</p>
     *
     * @param folder the folder to start from
     * @param fields the fields to request when listing each folder's children, or {@code null} to
     *        let Box pick its own default set. Only {@code type}, {@code id} and {@code name} are
     *        read here, and every entry is handed to its consumer as a bare {@link BoxFile} or
     *        {@link BoxFolder} that the consumer re-fetches - so a longer list only inflates every
     *        {@code GET /folders/{id}/items} response, and a name this endpoint rejects fails the
     *        whole walk with a {@code 400} that the retry below does not catch.
     * @param fileConsumer a consumer to process each file
     * @param folderConsumer a consumer to process each descendant folder, or {@code null} to
     *        only recurse into folders without surfacing them
     */
    public void getFiles(final BoxFolder folder, final String[] fields, final Consumer<BoxFile> fileConsumer,
            final Consumer<BoxFolder> folderConsumer) {
        if (logger.isDebugEnabled()) {
            logger.debug("Crawling folder {}", folder.getID());
        }
        final Iterable<BoxItem.Info> children;
        if (fields != null) {
            children = folder.getChildren(fields);
        } else {
            children = folder.getChildren();
        }
        final Consumer<BoxItem.Info> processor = info -> {
            if (logger.isDebugEnabled()) {
                logger.debug("item info: {}:{}", info.getID(), info.getName());
            }
            switch (info.getType()) {
            case ITEM_TYPE_FILE:
                fileConsumer.accept(new BoxFile(this, info.getID()));
                break;
            case ITEM_TYPE_FOLDER:
                final BoxFolder childFolder = getFolder(info.getID());
                if (folderConsumer != null) {
                    folderConsumer.accept(childFolder);
                }
                getFiles(childFolder, fields, fileConsumer, folderConsumer);
                break;
            default:
                logger.warn("Unknown item type: {}", info.getType());
                break;
            }
        };
        children.forEach(info -> {
            for (int i = 0; i < maxRetryCount; i++) {
                try {
                    processor.accept(info);
                    return;
                } catch (final RuntimeException e) {
                    if (!isUnauthorized(e)) {
                        throw e;
                    }
                    if (logger.isDebugEnabled()) {
                        logger.debug("Failed to access {}", info.getID(), e);
                    }
                }
                if (i + 1 >= maxRetryCount) {
                    break;
                }
                final com.box.sdkgen.client.BoxClient con = connection;
                // Guarded by this client, not by auth: forUser() copies the auth reference into
                // every per-user client, so locking on it would make one monitor serialise a
                // field - connection - that is per client.
                synchronized (this) {
                    if (con == connection) {
                        createConnection();
                    }
                }
                // Rebuilding the connection performs a JWT token exchange. Without a pause, a
                // persistently-401 item would burn maxRetryCount of them back to back against an
                // API limited to 1000 requests per minute per user.
                sleepForRetry();
            }
            logger.warn("Skipped {} after {} attempt(s): every attempt was rejected with 401 (Unauthorized).", info.getID(), maxRetryCount);
            itemsSkipped = true;
        });
    }

    /**
     * Whether {@link #getFiles} gave up on an item which kept answering {@code 401}, so that the crawl
     * did not see everything.
     *
     * @return true if an item was skipped
     */
    public boolean hasSkippedItems() {
        return itemsSkipped;
    }

    /** Returns whether Box answered {@code 401}, directly or as a cause of the exception. */
    private static boolean isUnauthorized(final Throwable e) {
        final Set<Throwable> seen = new HashSet<>();
        for (Throwable cause = e; cause != null && seen.add(cause); cause = cause.getCause()) {
            if (cause instanceof final BoxAPIError error) {
                return error.getResponseInfo().getStatusCode() == 401;
            }
        }
        return false;
    }

    /**
     * Waits between two attempts of the {@code 401} retry loop in {@link #getFiles}.
     *
     * @see #RETRY_INTERVAL
     */
    protected void sleepForRetry() {
        try {
            Thread.sleep(RETRY_INTERVAL);
        } catch (final InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new InterruptedRuntimeException(e);
        }
    }

    /**
     * Gets an input stream for the content of a given file.
     * @param file the file to download
     * @return an input stream for the file content
     * @throws CrawlingAccessException if the download fails
     */
    public InputStream getFileInputStream(final BoxFile file) {
        try (final DeferredFileOutputStream dfos =
                new DeferredFileOutputStream((int) maxCachedContentSize, "crawler-BoxClient-", ".out", SystemUtils.getJavaIoTmpDir())) {
            file.download(dfos);
            dfos.flush();
            if (dfos.isInMemory()) {
                return new ByteArrayInputStream(dfos.getData());
            }
            return new TemporaryFileInputStream(dfos.getFile());
        } catch (final BoxAPIError e) {
            throw new CrawlingAccessException(
                    "Failed to create an input stream from " + file.getID() + " -> " + e.getResponseInfo().getRawBody(), e);
        } catch (final Exception e) {
            throw new CrawlingAccessException("Failed to create an input stream from " + file.getID(), e);
        }
    }

    /**
     * Switches the API connection to act as the application's service account.
     */
    public void asSelf() {
        connection = newConnection();
    }

    /**
     * Switches the API connection to act as a specific user.
     * @param userId the ID of the user to impersonate
     */
    public void asUser(final String userId) {
        connection = connection.withAsUserHeader(userId);
    }

    /**
     * Returns a client bound to a single user, backed by its own connection.
     *
     * <p>{@link #asUser(String)} changes the identity of the client it is called on.
     * Worker threads crawling one user's files can still be running when the caller
     * moves on to the next user, so changing a shared client risks issuing a request
     * under the wrong identity. Each user therefore gets an independent client that
     * is never touched by any other user's crawl; it shares this client's
     * authentication so that impersonating the user does not require its own token
     * exchange.</p>
     *
     * @param userId the ID of the user to act as
     * @return a client scoped to that user
     */
    public BoxClient forUser(final String userId) {
        final BoxClient userClient = new BoxClient();
        userClient.baseUrl = baseUrl;
        userClient.auth = auth;
        userClient.maxRetryCount = maxRetryCount;
        userClient.impersonatedUserId = userId;
        // init() is never called on userClient - it would no-op anyway, since baseUrl is
        // already set above - so maxCachedContentSize (the only inherited field this class
        // reads) must be copied explicitly or file downloads would silently stop honouring it.
        userClient.setMaxCachedContentSize(maxCachedContentSize);
        userClient.setInitParameterMap(initParamMap);
        final com.box.sdkgen.client.BoxClient con = newConnection();
        authenticate(con);
        userClient.networkSession = networkSession;
        userClient.connection = con.withAsUserHeader(userId);
        return userClient;
    }

    /**
     * The SDK's retry strategy, limited to {@code max_retry_attempts} retries of {@code 429} and
     * {@code 5xx} responses. A {@code 401} is left to {@link #getFiles}, which counts it against
     * {@code max_retry_count}, and a network error is not retried.
     */
    protected static class ApiRetryStrategy extends BoxRetryStrategy {

        /**
         * Constructs the strategy.
         *
         * @param maxRetries the number of retries after the first attempt
         */
        protected ApiRetryStrategy(final int maxRetries) {
            maxAttempts = Math.max(maxRetries, 0) + 1;
            maxRetriesOnException = 0;
        }

        @Override
        public boolean shouldRetry(final FetchOptions fetchOptions, final FetchResponse fetchResponse, final int attemptNumber) {
            return fetchResponse.getStatus() != 401 && super.shouldRetry(fetchOptions, fetchResponse, attemptNumber);
        }
    }

    /**
     * Keeps the access token in memory and reports it as absent shortly before it expires, so
     * that the SDK replaces it before Box rejects it.
     */
    protected static class ExpiringTokenStorage implements TokenStorage {

        private record Entry(AccessToken token, long expiresAt) {
        }

        private volatile Entry entry;

        /** Constructs an empty storage. */
        protected ExpiringTokenStorage() {
        }

        @Override
        public void store(final AccessToken token) {
            final Long expiresIn = token.getExpiresIn();
            entry = new Entry(token, expiresIn == null ? Long.MAX_VALUE : System.currentTimeMillis() + expiresIn * 1000L);
        }

        @Override
        public AccessToken get() {
            final Entry current = entry;
            return current != null && System.currentTimeMillis() < current.expiresAt() - TOKEN_EXPIRY_MARGIN ? current.token() : null;
        }

        @Override
        public void clear() {
            entry = null;
        }
    }

    /** Iterates the entries of a listing Box pages with markers. */
    private static class PagedIterator<T> implements Iterator<T> {

        private final Function<String, JsonNode> pages;

        private final Function<JsonNode, T> factory;

        private Iterator<JsonNode> entries;

        private String marker;

        PagedIterator(final Function<String, JsonNode> pages, final Function<JsonNode, T> factory) {
            this.pages = pages;
            this.factory = factory;
        }

        @Override
        public boolean hasNext() {
            while (entries == null || !entries.hasNext() && StringUtil.isNotEmpty(marker)) {
                final JsonNode page = pages.apply(marker);
                entries = page.path("entries").iterator();
                marker = page.path("next_marker").asText(null);
            }
            return entries.hasNext();
        }

        @Override
        public T next() {
            if (!hasNext()) {
                throw new NoSuchElementException();
            }
            return factory.apply(entries.next());
        }
    }

}
