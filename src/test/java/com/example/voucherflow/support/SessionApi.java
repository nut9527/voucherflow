package com.example.voucherflow.support;

import static org.assertj.core.api.Assertions.assertThat;

import java.net.CookieManager;
import java.net.CookiePolicy;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.Map;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

public final class SessionApi {
    private static final JsonMapper JSON = JsonMapper.builder().findAndAddModules().build();
    private final HttpClient client =
            HttpClient.newBuilder()
                    .cookieHandler(new CookieManager(null, CookiePolicy.ACCEPT_ALL))
                    .build();
    private final String base;
    private String csrfHeader, csrfToken;

    public SessionApi(String base, String user, String password) throws Exception {
        this.base = base;
        csrf();
        var login =
                HttpRequest.newBuilder(URI.create(base + "/api/auth/login"))
                        .header(csrfHeader, csrfToken)
                        .header("Content-Type", "application/x-www-form-urlencoded")
                        .POST(
                                HttpRequest.BodyPublishers.ofString(
                                        "username=" + user + "&password=" + password))
                        .timeout(Duration.ofSeconds(10))
                        .build();
        assertThat(client.send(login, HttpResponse.BodyHandlers.ofString()).statusCode())
                .isEqualTo(200);
        csrf();
    }

    private void csrf() throws Exception {
        var response =
                client.send(
                        HttpRequest.newBuilder(URI.create(base + "/api/auth/csrf"))
                                .GET()
                                .timeout(Duration.ofSeconds(10))
                                .build(),
                        HttpResponse.BodyHandlers.ofString());
        var data = JSON.readTree(response.body()).path("data");
        csrfHeader = data.path("headerName").asString();
        csrfToken = data.path("token").asString();
    }

    public JsonNode call(String method, String path, Object body, int status) throws Exception {
        return call(method, path, body, status, Map.of());
    }

    public JsonNode call(
            String method, String path, Object body, int status, Map<String, String> headers)
            throws Exception {
        var response = exchange(method, path, body, headers, HttpResponse.BodyHandlers.ofString());
        assertThat(response.statusCode())
                .withFailMessage("%s %s: %s", method, path, response.body())
                .isEqualTo(status);
        return JSON.readTree(response.body()).path("data");
    }

    public <T> HttpResponse<T> exchange(
            String method,
            String path,
            Object body,
            Map<String, String> headers,
            HttpResponse.BodyHandler<T> handler)
            throws Exception {
        var request =
                HttpRequest.newBuilder(URI.create(base + path))
                        .header(csrfHeader, csrfToken)
                        .header("Content-Type", "application/json")
                        .timeout(Duration.ofSeconds(10))
                        .method(
                                method,
                                body == null
                                        ? HttpRequest.BodyPublishers.noBody()
                                        : HttpRequest.BodyPublishers.ofString(
                                                JSON.writeValueAsString(body)));
        headers.forEach(request::header);
        return client.send(request.build(), handler);
    }
}
