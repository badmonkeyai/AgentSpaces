/*
 * Copyright 2026 Bad Monkey, Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *      https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package ai.badmonkey.agentspaces.a2a;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.sun.net.httpserver.Headers;
import com.sun.net.httpserver.HttpContext;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpPrincipal;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;

/**
 * The HTTP+JSON binding's view of a JSON-RPC answer (A2A 1.0 §11, srad/agentspaces-springai-agent.md SAA-A-15): the
 * gateway's JSON-RPC 1.0 handlers answer through this exchange, which unwraps each envelope. A result is the HTTP
 * body with status 200; an error is the Google API error shape ({@code {"error":{"code","status","message",
 * "details"}}}) with the matching HTTP status; a server-sent event's envelope is unwrapped event by event. One set of
 * handlers then serves both bindings, with the same states, interrupts, cancels, pushes and caller checks.
 */
final class A2aRestExchange extends HttpExchange {

    private final HttpExchange delegate;
    private final ObjectMapper json;
    private final ByteArrayOutputStream buffer = new ByteArrayOutputStream();
    private boolean streaming;
    private int status = 200;
    private OutputStream body;

    A2aRestExchange(HttpExchange delegate, ObjectMapper json) {
        this.delegate = delegate;
        this.json = json;
    }

    @Override
    public void sendResponseHeaders(int rCode, long responseLength) throws IOException {
        status = rCode;
        String type = delegate.getResponseHeaders().getFirst("Content-Type");
        streaming = type != null && type.startsWith("text/event-stream");
        if (streaming) {
            delegate.sendResponseHeaders(rCode, 0);
        }
    }

    @Override
    public OutputStream getResponseBody() {
        if (body == null) {
            body = streaming ? new EventStream() : new Buffered();
        }
        return body;
    }

    /** A whole answer: unwrapped when the stream closes. */
    private final class Buffered extends OutputStream {
        @Override
        public void write(int b) {
            buffer.write(b);
        }

        @Override
        public void write(byte[] b, int off, int len) {
            buffer.write(b, off, len);
        }

        @Override
        public void close() throws IOException {
            byte[] raw = buffer.toByteArray();
            int code = status;
            byte[] out = raw;
            try {
                JsonNode envelope = json.readTree(raw);
                if (envelope.has("jsonrpc")) {
                    if (envelope.has("error")) {
                        ObjectNode error = restError(envelope.path("error"));
                        code = error.path("error").path("code").asInt(500);
                        out = json.writeValueAsBytes(error);
                    } else {
                        code = 200;
                        out = json.writeValueAsBytes(envelope.path("result"));
                    }
                }
            } catch (IOException e) {
                // not JSON: pass it through as it is
            }
            delegate.getResponseHeaders().set("Content-Type", "application/json; charset=utf-8");
            delegate.sendResponseHeaders(code, out.length);
            try (OutputStream o = delegate.getResponseBody()) {
                o.write(out);
            }
        }
    }

    /** Server-sent events: each {@code data:} line's envelope unwrapped as it is written. */
    private final class EventStream extends OutputStream {
        private final ByteArrayOutputStream pending = new ByteArrayOutputStream();

        @Override
        public void write(int b) throws IOException {
            pending.write(b);
            drain();
        }

        @Override
        public void write(byte[] b, int off, int len) throws IOException {
            pending.write(b, off, len);
            drain();
        }

        private void drain() throws IOException {
            String text = pending.toString(StandardCharsets.UTF_8);
            int end;
            while ((end = text.indexOf("\n\n")) >= 0) {
                String event = text.substring(0, end);
                text = text.substring(end + 2);
                if (event.startsWith("data: ")) {
                    JsonNode envelope = json.readTree(event.substring(6));
                    JsonNode payload = envelope.has("error") ? restError(envelope.path("error"))
                            : envelope.path("result");
                    OutputStream o = delegate.getResponseBody();
                    o.write(("data: " + json.writeValueAsString(payload) + "\n\n").getBytes(StandardCharsets.UTF_8));
                    o.flush();
                }
            }
            pending.reset();
            pending.write(text.getBytes(StandardCharsets.UTF_8));
        }

        @Override
        public void flush() throws IOException {
            delegate.getResponseBody().flush();
        }

        @Override
        public void close() throws IOException {
            delegate.getResponseBody().close();
        }
    }

    /** A JSON-RPC error as the Google API error the HTTP+JSON binding answers with. */
    ObjectNode restError(JsonNode rpcError) {
        int rpc = rpcError.path("code").asInt(-32603);
        int http;
        String grpc;
        switch (rpc) {
            case -32001 -> { http = 404; grpc = "NOT_FOUND"; }
            case -32002 -> { http = 409; grpc = "FAILED_PRECONDITION"; }
            case -32003, -32004, -32601, -32007 -> { http = 501; grpc = "UNIMPLEMENTED"; }
            case -32005 -> { http = 415; grpc = "INVALID_ARGUMENT"; }
            case -32600, -32602, -32700, -32009 -> { http = 400; grpc = "INVALID_ARGUMENT"; }
            case -32000 -> { http = 503; grpc = "UNAVAILABLE"; }
            default -> { http = 500; grpc = "INTERNAL"; }
        }
        ObjectNode out = json.createObjectNode();
        ObjectNode error = out.putObject("error");
        error.put("code", http);
        error.put("status", grpc);
        error.put("message", rpcError.path("message").asText(""));
        if (rpcError.path("data").isArray()) {
            error.set("details", rpcError.path("data"));
        }
        return out;
    }

    // ---------------------------------------------------------------- delegation

    @Override
    public Headers getRequestHeaders() {
        return delegate.getRequestHeaders();
    }

    @Override
    public Headers getResponseHeaders() {
        return delegate.getResponseHeaders();
    }

    @Override
    public URI getRequestURI() {
        return delegate.getRequestURI();
    }

    @Override
    public String getRequestMethod() {
        return delegate.getRequestMethod();
    }

    @Override
    public HttpContext getHttpContext() {
        return delegate.getHttpContext();
    }

    @Override
    public void close() {
        delegate.close();
    }

    @Override
    public InputStream getRequestBody() {
        return delegate.getRequestBody();
    }

    @Override
    public InetSocketAddress getRemoteAddress() {
        return delegate.getRemoteAddress();
    }

    @Override
    public int getResponseCode() {
        return status;
    }

    @Override
    public InetSocketAddress getLocalAddress() {
        return delegate.getLocalAddress();
    }

    @Override
    public String getProtocol() {
        return delegate.getProtocol();
    }

    @Override
    public Object getAttribute(String name) {
        return delegate.getAttribute(name);
    }

    @Override
    public void setAttribute(String name, Object value) {
        delegate.setAttribute(name, value);
    }

    @Override
    public void setStreams(InputStream i, OutputStream o) {
        delegate.setStreams(i, o);
    }

    @Override
    public HttpPrincipal getPrincipal() {
        return delegate.getPrincipal();
    }
}
