---
title: How do I configure Deephaven Community Core to use another port?
---

Deephaven listens on port `10000` by default. How you change the port depends on how you run Deephaven. The following examples use port `9999`.

- **Docker**: Change the first number in the port mapping, which is the port on your machine. The second number is the port inside the container, so leave it as `10000`:

  ```sh
  docker run --name deephaven -p 9999:10000 ghcr.io/deephaven/server:latest
  ```

- **Docker Compose**: Set the `DEEPHAVEN_PORT` environment variable, which Deephaven's `docker-compose.yml` files read:

  ```sh
  DEEPHAVEN_PORT=9999 docker compose up
  ```

- **pip**: Pass `--port` to the `deephaven server` command, or `port` to the [`Server`](../../getting-started/pip-install.md) constructor in Python:

  ```sh
  deephaven server --port 9999
  ```

- **Production application**: Set the `http.port` [configuration property](../../how-to-guides/configuration/configuration-properties.md#server-configuration):

  ```sh
  START_OPTS="-Dhttp.port=9999" ./server-jetty-<version>/bin/start
  ```

Then connect to the new port, such as `http://localhost:9999`. For more about Docker, see [Change the port](../../getting-started/docker-install.md#change-the-port).

> [!NOTE]
> These FAQ pages contain answers to questions about Deephaven Community Core that our users have asked in our [Community Slack](/slack). If you have a question that is not in our documentation, [join our Community](/slack) and we'll be happy to help!
