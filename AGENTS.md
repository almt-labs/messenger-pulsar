# AGENTS.md

This file provides guidance to AI coding agents when working with code in this repository.

## What this is

A Symfony Messenger transport for Apache Pulsar, packaged as a Symfony bundle (`almt-labs/messenger-pulsar-bundle`, namespace `AlmtLabs\MessengerPulsarBundle\`). The bundle lives in `messenger-pulsar-bundle/`. The root directory is a minimal Symfony 6.4 host app (PHP >= 8.1, the Docker image uses 8.2) that installs the bundle through a Composer `path` repository (`"almt-labs/messenger-pulsar-bundle": "@dev"`). That way the bundle can be developed and tried out in a real kernel. Nearly all real work happens in `messenger-pulsar-bundle/src/`. The root `src/` holds `Kernel.php` and a small demo that uses the transport: the `SendPasswordResetEmail` message, its handler, and `PublishSendPasswordResetEmailCommand`, which dispatches it.

## Current state (work in progress)

- The transport is built on the Pulsar PHP client (`Pulsar\` namespace, from `ikilobyte/pulsar-client-php`), which the bundle requires (`^1.4`). The bundle also requires `ext-bcmath` and `ext-zlib`: the forked `Consumer` always publishes retries with zlib compression. `ext-zstd` is only suggested, for `producer.compression_type: ZSTD`.
- `MessengerPulsarBundle` is an empty `AbstractBundle`. For now the host app wires the transport in `config/services.yaml`: it registers `PulsarTransportFactory` (tags `messenger.transport_factory` and `monolog.logger`, channel `pulsar`) and `SendFailedMessageForRetryListenerDecorator` (which decorates `messenger.retry.send_failed_message_for_retry_listener`). This wiring should move into the bundle (`loadExtension()`/`configure()` or a services file) before the bundle can be used on its own.
- `config/packages/messenger.yaml` defines Pulsar transports for the demo: a `failed` transport (`retry_topic: same`), a consumer-only `consumer` transport and a producer-only `send_password_reset_email_producer` transport.
- `phpstan.dist.neon` exists (level 10, `phpVersion: 80200`). It analyses `bin/`, `src/`, `tests/` and `messenger-pulsar-bundle/src/`.
- Tests live only in the root `tests/` (namespace `App\Tests\`); the bundle has no `tests/` of its own. `tests/Unit/` mirrors the bundle's `src/` path (e.g. `tests/Unit/Transport/Connection/Producer/ProducerConnectionTest.php`, namespace `App\Tests\Unit\Transport\Connection\Producer`). `phpunit.dist.xml` defines the `unit` and `integration` suites and counts `messenger-pulsar-bundle/src` in coverage. The `integration` suite (`tests/Integration/`) needs the Pulsar broker of the Docker stack and a provisioned `almt-labs/test` namespace (`make pulsar-provision` creates it with deduplication enabled). `tests/Integration/Transport/PulsarSenderTest.php` and `PulsarReceiverTest.php` each test one class against the broker: the other side of each test doesn't go through the other half of the transport (the sender test reads with the bundle's forked `Consumer` directly, the receiver test publishes with the client library's own `Pulsar\Producer`). Their base class `PulsarIntegrationTestCase` gives each test its own topic, reads the DSN and token from `MESSENGER_TRANSPORT_DSN`/`MESSENGER_TOKEN` in `.env.test`, and has the raw clients and the polling helpers. `PulsarTransport` is only a facade; a later Symfony Messenger test (worker, retry listener decorator, `failed` transport) is meant to cover it. Run the suite with `make test suite=integration`.

## Commands

Everything runs through Docker via the `Makefile`. `compose.yaml` has three services:

- `app`, built from the `app_dev` stage of `Dockerfile` (PHP 8.2 CLI + Symfony CLI, with the Xdebug and zstd extensions; runs as `www-data` remapped to the host UID/GID) with the repo root mounted at `/app`. It depends on `pulsar`, so any `make run` also starts Pulsar.
- `pulsar`, a standalone Apache Pulsar (`PULSAR_VERSION` in `.env`) with JWT token authentication, on `127.0.0.1:6650`. Its data is in the `pulsar_data` volume.
- `dekaf`, a web UI for Pulsar on `http://localhost:8090`.

The Makefile loads `.env`, `.env.dev` and `.env.local`, so `APP_ENV`/`APP_DEBUG` and the Pulsar tokens come from there.

- `make build` / `make rebuild`: build the image (pass `service=` and `options=`)
- `make up` / `make down`, `make log`
- `make run cmd="..."` runs in a new container, and `make exec cmd="..."` runs in the running one; `make bash` / `make shell` open a shell
- `make symfony cmd="..."` runs the Symfony CLI in the `app` container; `make composer cmd="..."` and `make console cmd="..."` go through it (`symfony composer`, `symfony console`)
- `make dependency` deletes `vendor/` (with `sudo`) and runs `composer install`; `make cache` clears the cache; `make bundle-clean` deletes the bundle's own `vendor/` and `composer.lock`; `make refresh` runs bundle-clean + dependency + cache; `make deploy` = build + refresh + up
- Pulsar: `make pulsar cmd="..."` and `make pulsar-admin cmd="..."` run `bin/pulsar`/`bin/pulsar-admin` in the `pulsar` container (`pulsar-admin` authenticates with `PULSAR_ADMIN_TOKEN`); `make pulsar-create-token subject=...` creates a JWT; `make pulsar-provision` waits for Pulsar, creates the `TENANTS` and `NAMESPACES` from the env files and enables deduplication on the `DEDUPLICATION_NAMESPACES`; `make pulsar-reset` stops the stack and deletes the `pulsar_data` volume
- `make stan opt="..."` (uses `phpstan.dist.neon`; a local `phpstan.neon` override is git-ignored)
- `make cs-fixer` only checks (`php-cs-fixer check`) and takes `cmd=`, not `opt=`: `make cs-fixer cmd="check --diff path/to/File.php"` checks one file. `make cs-fixer-fix opt="..."` fixes files. Both run on the whole project unless you give a path; to check or fix only the files you changed, pass their paths.
- `make lint` (cs-fixer check + stan), `make requirements` (Composer platform and Symfony requirements), `make security` (Composer audit, Symfony security check and a Trivy filesystem scan), `make check` (requirements + lint + security)
- Xdebug 3 is installed in the image (`docker/php/conf.d/xdebug.ini`). `XDEBUG_MODE` is read as an env var when PHP starts, and it flows from the Makefile's env files through Compose into the container. `.env.dev` sets `debug`, and the `test` target overrides it with `debug,coverage`. `.env.test` has no effect on it. To override it for one command, pass it as a make variable (`make test XDEBUG_MODE=off`), since a shell env var loses to the values in the env files. To change your own default, set it in `.env.local`. It connects to `host.docker.internal:9003` and starts with every request. `.vscode/launch.json` maps `/app` to the workspace; for PhpStorm, the server name is `messenger-pulsar`.
- `make test target=path/to/Test.php suite=unit|integration filter='regex' opt="..."` runs `bin/phpunit`; `filter` is wrapped in single quotes, so regex characters like `|` are safe (it cannot itself contain a single quote)

## Code style

- Keep every line at **120 characters or fewer** (`.editorconfig` sets `max_line_length = 120`). PHP-CS-Fixer has no line-length rule, so this is not checked automatically. Wrap long lines yourself: put each call argument or array element on its own line, with a trailing comma. Long `sprintf()` messages in `throw` statements need this most. `single_line_throw` is turned off in `.php-cs-fixer.dist.php` so cs-fixer keeps these throws wrapped instead of joining them back onto one line.
- To find lines that are too long: `grep -rnE '^.{121,}$' --include=*.php messenger-pulsar-bundle/src src tests bin`

## Architecture

All code is in `messenger-pulsar-bundle/src/Transport/`.

- **`PulsarTransportFactory`**: handles DSNs that start with `pulsar://` or `pulsar+ssl://`. The `@phpstan-type PulsarConfig` docblock is the authoritative schema for transport `options`: `topic`, `connection` (timeout, JWT, proxy, TLS), `producer`, and `consumer` (topic/topics, `retry_topic`, subscription name/type/initial_position, reconnect_policy). It builds both sides, the `PulsarSender` (with its `ProducerFactory`) and the `PulsarReceiver` (with its `ConsumerFactory`), and passes them to a new `PulsarTransport`. None of these constructors connect or read config.
- **`PulsarTransport`**: a thin facade that forwards each call to the `PulsarSender` or the `PulsarReceiver`. It also implements `ListableReceiverInterface` and `MessageCountAwareInterface`, and exposes `sendToRetry()`.
- **`Connection/`** has one subfolder per side, `Producer/` and `Consumer/`, each holding a factory and a connection. `Consumer/` also holds `Consumer`, the fork of the client library's consumer (see the retry design below). `ClientOptionsConfigurator` and `MessageHelper` are used by both sides, so they stay directly in `Connection/`.
- **`Producer/ProducerFactory`** / **`Consumer/ConsumerFactory`**: these turn the config into `ProducerOptions`/`ConsumerOptions` (`createOptions()`, pure and unit-testable), resolve the client name (`getName()`), and create and connect the client (`create()`). They also validate the config and throw `OptionsException` for invalid values, including values the client would otherwise silently replace (for example `consumer.receive_queue_size` must be greater than 0). `ProducerFactory` also resolves the topic (`getTopic()`) and maps `compression_type` to the client's compression constant (`getCompressionType()`). `ConsumerFactory` owns the retry topic rules: the private `getTopics()` builds the list the consumer subscribes to, `getRetryTopic()` gives the topic a failed message is sent to, both use the same private `deriveRetryTopic()`, and the `RETRY_TOPIC_*` constants name the two modes. Each config rule that can be tested on its own has its own method, so tests assert on plain values rather than on client objects. They are not `final`: `PulsarSenderTest`/`PulsarReceiverTest` mock only `create()`, so the real config rules still run. The static `ClientOptionsConfigurator::configure()` applies the shared `connection` config (timeout, JWT, proxy, TLS) for both.
- **`Producer/ProducerConnection`** / **`Consumer/ConsumerConnection`** (both call the static methods of `MessageHelper`, which build message options and check the returned message ID): each receives a client that is already connected, does the operations (send; or receive, ack, retry, list) and closes the client in `__destruct()`. They have no lazy logic and don't read config: `ConsumerConnection::sendToRetry()` receives the retry topic already resolved by `PulsarReceiver`. Their tests pass a mocked client directly.
- **`PulsarSender`** / **`PulsarReceiver`**: they log, and they convert Pulsar client exceptions into Messenger's `TransportException`. They also create their connection on first use (see below).
- **Stamps**: `MessageKeyStamp` (Pulsar message key) and `MessageSequenceIdStamp` (sequence id) are set by users when sending. `PulsarReceivedStamp` is non-sendable and carries the received `Pulsar\Message`, which is needed for ack and retry.

### Lazy consumer and producer (by design)

`PulsarTransportFactory` builds both sides for every transport, but each side connects and reads its config only when one of its methods is called. This has two reasons. **Keep both.**

1. **A transport can be only a producer or only a consumer.** A transport's config may contain just a `producer` section or just a `consumer` section. A side that is never used never connects and never reads its config section, so its missing config never causes an error.
2. **Errors are reported inside the method that was called.** A broker that is down or a bad config (for example "No producer configured…") must fail inside `PulsarSender::send()` or a `PulsarReceiver` method (`get()`, `ack()`, `sendToRetry()`…). Their `try/catch` logs the error and turns it into Messenger's `TransportException`.
   - `PulsarSender::getProducerConnection()` and `PulsarReceiver::getConsumerConnection()` create and connect the client and build the connection on first use, inside those `try/catch` blocks. They call `getTopic()`/`getName()` first, so a missing config section fails before any connection attempt. If it fails, nothing is cached and the next call tries again.
   - `ProducerFactory` and `ConsumerFactory` are built in `PulsarTransportFactory`, before those `try/catch` blocks, so they read and validate their config section only inside their methods (`getProducerConfig()`/`getConsumerConfig()`), never in their constructors.
   - Anything that runs in `PulsarTransportFactory::createTransport()` happens before those `try/catch` blocks. An error there would reach the container as a raw `Pulsar\Exception\…`, and nothing would log it. So never connect a client, or read or validate config, in `PulsarTransportFactory`, in `PulsarTransport`, or in a constructor of the objects they build.

### Retry design (Retry Letter Topic rather than nack)

This is the main cross-cutting design choice. Two adapted classes work together to make it happen:

1. **`Connection/Consumer/Consumer`** is a fork of the client library's `Consumer`. It removes the negative-acknowledgement redelivery and adds `sendToRetry()`, which publishes to a retry topic. Its docblock lists every change from upstream, so keep that list current when you edit the fork.
2. **`SymfonyMessenger/EventListener/SendFailedMessageForRetryListenerDecorator`** is a near-copy of Symfony's `SendFailedMessageForRetryListener`. For a `PulsarTransport`, it calls `$transport->sendToRetry()` instead of re-sending to the same transport. Every other transport goes to the inner listener unchanged.

`consumer.retry_topic` can be `derived` (the default) or `same`. With `derived`, retries go to `<topic>-<subscription>-retry`, so each subscription gets its own retries. The consumer then subscribes to each original topic followed by its derived retry topic, without duplicates. A topic that already ends in `-<subscription>-retry` (after removing any `-partition-N` suffix) is its own retry topic, so a message that fails again stays on the same retry topic instead of going to a new one. The delay comes from Messenger's retry strategy and is passed as Pulsar's delayed-delivery seconds.
