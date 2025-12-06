package tech.kirouski.allure.grpc.interceptor;

import com.google.protobuf.Message;
import com.google.protobuf.util.JsonFormat;
import io.grpc.CallOptions;
import io.grpc.Channel;
import io.grpc.ClientCall;
import io.grpc.ClientInterceptor;
import io.grpc.ForwardingClientCall;
import io.grpc.ForwardingClientCallListener;
import io.grpc.Metadata;
import io.grpc.MethodDescriptor;
import io.grpc.Status;
import io.qameta.allure.Allure;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Base64;

public class AllureGrpcInterceptor implements ClientInterceptor {

    @Override
    public <ReqT, RespT> ClientCall<ReqT, RespT> interceptCall(
            MethodDescriptor<ReqT, RespT> method,
            CallOptions callOptions,
            Channel next) {

        String authority = null;
        try {
            authority = next.authority();
        } catch (Throwable ignored) {
        }
        final String finalUrl = resolveUrl(authority);

        return new ForwardingClientCall.SimpleForwardingClientCall<ReqT, RespT>(
                next.newCall(method, callOptions)) {

            private ReqT requestMessage;
            private long startTime;
            private Map<String, String> responseInitialHeaders = new HashMap<>();
            private Map<String, String> responseTrailers = new HashMap<>();
            private List<String> responseBodies = new ArrayList<>();

            @Override
            public void start(ClientCall.Listener<RespT> responseListener, Metadata headers) {
                startTime = System.currentTimeMillis();

                Map<String, String> requestHeaders = extractAllMetadata(headers);

                String methodName = method.getFullMethodName();
                String serviceName = method.getServiceName();

                final String finalMethodName = methodName;
                final String finalServiceName = serviceName;
                final Map<String, String> finalRequestHeaders = requestHeaders;

                super.start(new ForwardingClientCallListener.SimpleForwardingClientCallListener<RespT>(responseListener) {
                    @Override
                    public void onHeaders(Metadata headers) {
                        responseInitialHeaders = extractAllMetadata(headers);
                        super.onHeaders(headers);
                    }

                    @Override
                    public void onMessage(RespT message) {
                        String responseBody = formatMessage(message);
                        responseBodies.add(responseBody);

                        super.onMessage(message);
                    }

                    @Override
                    public void onClose(Status status, Metadata trailers) {
                        responseTrailers = extractAllMetadata(trailers == null ? new Metadata() : trailers);

                        long duration = System.currentTimeMillis() - startTime;
                        String requestBody = requestMessage != null ? formatMessage(requestMessage) : "";
                        String aggregatedResponse = String.join("\n---\n", responseBodies);
                        String statusLine = buildStatusLine(status);

                        Allure.addAttachment("gRPC Request",
                                "text/plain",
                                buildRequestAttachment(finalMethodName, finalServiceName, finalUrl, finalRequestHeaders, requestBody),
                                "txt");

                        Allure.addAttachment("gRPC Response",
                                "text/plain",
                                buildResponseAttachment(finalMethodName, duration, aggregatedResponse, responseInitialHeaders, responseTrailers, statusLine),
                                "txt");

                        if (!status.isOk()) {
                            String errorDetails = String.format("Status: %s%nCode: %s%nDescription: %s",
                                    status.getCode(), status.getCode().name(), status.getDescription());

                            Allure.addAttachment("gRPC Error",
                                    "text/plain",
                                    buildErrorAttachment(finalMethodName, errorDetails, trailers),
                                    "txt");
                        }
                        super.onClose(status, trailers);
                    }
                }, headers);
            }

            @Override
            public void sendMessage(ReqT message) {
                requestMessage = message;
                super.sendMessage(message);
            }
        };
    }

    private String buildRequestAttachment(String methodName, String serviceName, String url, Map<String, String> headers, String body) {
        StringBuilder sb = new StringBuilder();
        sb.append("gRPC Request\n");
        sb.append("============\n\n");
        sb.append("Service: ").append(serviceName).append("\n");
        sb.append("Method: ").append(methodName).append("\n");
        if (url != null && !url.isEmpty()) {
            sb.append("URL: ").append(url).append("\n");
        }

        if (!headers.isEmpty()) {
            sb.append("\nMetadata (outgoing):\n");
            headers.forEach((key, value) -> sb.append("  ").append(key).append(": ").append(value).append("\n"));
        }

        sb.append("\nBody:\n");
        if (body != null && !body.isEmpty()) {
            sb.append(body);
        } else {
            sb.append("{}");
        }

        return sb.toString();
    }

    private String buildResponseAttachment(String methodName, long duration, String body, Map<String, String> initialHeaders, Map<String, String> trailers, String statusLine) {
        StringBuilder sb = new StringBuilder();
        sb.append("gRPC Response\n");
        sb.append("=============\n\n");
        if (statusLine != null && !statusLine.isEmpty()) {
            sb.append("Status: ").append(statusLine).append("\n");
        }
        sb.append("Method: ").append(methodName).append("\n");
        sb.append("Duration: ").append(duration).append(" ms\n");

        sb.append("\nBody:\n");
        if (body != null && !body.isEmpty()) {
            sb.append(body);
        } else {
            sb.append("{}");
        }

        if (!initialHeaders.isEmpty()) {
            sb.append("\n\nMetadata (initial headers):\n");
            initialHeaders.forEach((key, value) -> sb.append("  ").append(key).append(": ").append(value).append("\n"));
        }

        if (!trailers.isEmpty()) {
            sb.append("\nMetadata (trailers):\n");
            trailers.forEach((key, value) -> sb.append("  ").append(key).append(": ").append(value).append("\n"));
        }

        return sb.toString();
    }

    private String buildErrorAttachment(String methodName, String errorDetails, Metadata trailers) {
        StringBuilder sb = new StringBuilder();
        sb.append("gRPC Error\n");
        sb.append("==========\n\n");
        sb.append("Method: ").append(methodName).append("\n\n");
        sb.append(errorDetails);

        if (trailers != null && !trailers.keys().isEmpty()) {
            sb.append("\n\nTrailers:\n");
            Map<String, String> trailersMap = extractAllMetadata(trailers);
            trailersMap.forEach((key, value) -> sb.append("  ").append(key).append(": ").append(value).append("\n"));
        }

        return sb.toString();
    }

    private String formatMessage(Object message) {
        if (message == null) {
            return "null";
        }

        if (message instanceof Message) {
            try {
                return JsonFormat.printer()
                        .includingDefaultValueFields()
                        .preservingProtoFieldNames()
                        .print((Message) message);
            } catch (Exception e) {
                return ((Message) message).toString() + "\n\n(Ошибка форматирования в JSON: " + e.getMessage() + ")";
            }
        }

        return message.toString();
    }

    private Map<String, String> extractAllMetadata(Metadata metadata) {
        Map<String, List<String>> accumulator = new LinkedHashMap<>();
        for (String keyName : metadata.keys()) {
            if (keyName.endsWith("-bin")) {
                Metadata.Key<byte[]> binKey = Metadata.Key.of(keyName, Metadata.BINARY_BYTE_MARSHALLER);
                Iterable<byte[]> values = metadata.getAll(binKey);
                if (values != null) {
                    for (byte[] v : values) {
                        accumulator.computeIfAbsent(keyName, k -> new ArrayList<>())
                                .add("base64:" + Base64.getEncoder().encodeToString(v));
                    }
                }
            } else {
                Metadata.Key<String> strKey = Metadata.Key.of(keyName, Metadata.ASCII_STRING_MARSHALLER);
                Iterable<String> values = metadata.getAll(strKey);
                if (values != null) {
                    for (String v : values) {
                        accumulator.computeIfAbsent(keyName, k -> new ArrayList<>())
                                .add(v);
                    }
                }
            }
        }
        Map<String, String> result = new LinkedHashMap<>();
        for (Map.Entry<String, List<String>> e : accumulator.entrySet()) {
            result.put(e.getKey(), String.join(", ", e.getValue()));
        }
        return result;
    }

    private String buildStatusLine(Status status) {
        if (status == null) {
            return "";
        }
        Status.Code code = status.getCode();
        int numeric = code.value();
        String text = code.name();
        String description = status.getDescription();
        if (description == null || description.isEmpty()) {
            return numeric + " " + text;
        }
        return numeric + " " + text + " - " + description;
    }

    private String resolveUrl(String channelAuthority) {
        if (channelAuthority != null && !channelAuthority.isEmpty()) {
            return channelAuthority;
        }
        return null;
    }
}


