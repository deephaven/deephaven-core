---
title: How do I run Deephaven behind an AWS Application Load Balancer?
---

_I'm running Deephaven behind an AWS Application Load Balancer (ALB) on Kubernetes. When I try to access the IDE, I get an HTTP 500 error with a `NullPointerException` mentioning "host" is null. How do I fix this?_

Put a proxy, such as [nginx](https://nginx.org/en/docs/), between the ALB and Deephaven, and have it tell Deephaven which host the client asked for. The server log shows an error like this one:

```text
java.lang.NullPointerException: Cannot invoke "String.equalsIgnoreCase(String)" because "host" is null
    at org.eclipse.jetty.server.ForwardedRequestCustomizer.customize(ForwardedRequestCustomizer.java)
```

## Root cause

Deephaven's embedded Jetty server uses `ForwardedRequestCustomizer` to work out the host and port that the client originally requested. The error occurs when a request has all of these properties:

- It arrives over HTTP/2 without an `:authority` pseudo-header, which is where HTTP/2 carries the host name.
- It has an `X-Forwarded-Port` header, which [an ALB adds](https://docs.aws.amazon.com/elasticloadbalancing/latest/application/x-forwarded-headers.html) along with `X-Forwarded-For` and `X-Forwarded-Proto`.
- It has no `X-Forwarded-Host` header.

Jetty then has a forwarded port but no host to go with it. A `Host` header alone does not prevent the error on an HTTP/2 request.

## Solution: use a proxy sidecar

Deploy the proxy as a sidecar container in the Deephaven pod, and send the ALB's traffic to it. Configure the proxy to do two things:

- **Set the host**: Send Deephaven an `X-Forwarded-Host` header or an `:authority` pseudo-header that contains the host name the client used.
- **Use HTTP/2 to Deephaven**: Client libraries, such as the Python, Java, and C++ clients, communicate over gRPC, which requires HTTP/2. The IDE also works over HTTP/1.1. In nginx, use the [`grpc_pass`](https://nginx.org/en/docs/http/ngx_http_grpc_module.html) directive, or use `proxy_pass` with `proxy_http_version 2`, which requires nginx 1.29.4 or later.

## Set the ALB protocol version

By default, an ALB [sends requests to its targets over HTTP/1.1](https://docs.aws.amazon.com/elasticloadbalancing/latest/application/load-balancer-target-groups.html#target-group-protocol-version), and gRPC requests from the client libraries fail. Set the protocol version to `HTTP2`:

```yaml
alb.ingress.kubernetes.io/backend-protocol-version: "HTTP2"
```

Configure the proxy to accept HTTP/2 connections.

Don't use `GRPC` for a target that serves the IDE. With that setting, the ALB accepts only `POST` requests and answers others with an [HTTP 464 error](https://docs.aws.amazon.com/elasticloadbalancing/latest/application/load-balancer-troubleshooting.html), so a browser can't load the IDE's pages.

Both settings require an HTTPS listener on the ALB.

## Related configuration

If the proxy always connects to Deephaven over HTTP/2, you can set the `proxy.hint` [configuration property](../../how-to-guides/configuration/configuration-properties.md#server-configuration) to `true`. This changes two defaults:

- `http.http1` defaults to `false`, so Deephaven does not accept HTTP/1.1 connections.
- `http.websockets` defaults to `none`, which turns off WebSocket support.

If you set either of those properties yourself, your value takes precedence over the hint.

## Related documentation

- [Configuration properties](../../how-to-guides/configuration/configuration-properties.md)
- [Configure Deephaven to use another port](./configure-dh-to-use-another-port.md)
- [Why can't I read from S3?](./aws-timeout.md)

> [!NOTE]
> These FAQ pages contain answers to questions about Deephaven Community Core that our users have asked in our [Community Slack](/slack). If you have a question that is not in our documentation, [join our Community](/slack) and we'll be happy to help!
