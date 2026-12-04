# Messenger Pulsar

A [Symfony Messenger](https://symfony.com/doc/6.4/messenger.html) transport for
[Apache Pulsar](https://pulsar.apache.org/).

[![CI](https://github.com/almt-labs/messenger-pulsar/actions/workflows/ci.yml/badge.svg)](https://github.com/almt-labs/messenger-pulsar/actions/workflows/ci.yml)

This repository contains:

- [`messenger-pulsar-bundle/`](messenger-pulsar-bundle): the bundle, `almt-labs/messenger-pulsar-bundle`. **To
  install and use the transport, read its [README](messenger-pulsar-bundle/README.md).**
- The root: a small Symfony 6.4 application that installs the bundle, used to develop and test it. Its
  `config/packages/messenger.yaml` is a working example of a producer, a consumer and a failure transport.

## Try it

With Docker and Make:

```bash
make deploy
make console cmd="app:publish-send-password-reset-email"
make console cmd="messenger:consume consumer -vv"
```

The first command starts Pulsar and a web UI for it on <http://localhost:8090>, the second sends a message, and the
third consumes it.

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md) to set up the project, run the tests and the checks, and debug with Xdebug.

## License

MIT, see [LICENSE](LICENSE).
