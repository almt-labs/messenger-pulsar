# Messenger Pulsar Bundle

Symfony Messenger transport for Apache Pulsar.

## Requirements

- PHP >= 8.1
- Symfony Messenger 6.4
- `ext-bcmath`: the Pulsar client (`ikilobyte/pulsar-client-php`) encodes its protocol commands with
  `protobuf-php/protobuf`, which needs bcmath (or gmp) to encode negative integers. Without either extension,
  it throws `Negative integers are only supported with GMP or BC (64bit) intextensions.`

## Serializer

The transport works with any Messenger serializer. If you set the Symfony Serializer (JSON) as the
transport serializer, install its packages too:

```yaml
# config/packages/messenger.yaml
framework:
    messenger:
        serializer:
            default_serializer: messenger.transport.symfony_serializer
```

```bash
composer require symfony/serializer symfony/property-access
```

- `symfony/serializer` provides the `serializer` service used by `messenger.transport.symfony_serializer`.
  Without it, the container fails with `The service "messenger.transport.symfony_serializer" has a dependency on a
  non-existent service "serializer"`.
- `symfony/property-access` enables the `ObjectNormalizer`, which (de)normalizes the messages and the stamps.
  Without it, sending fails with `Could not normalize object of type "Symfony\Component\Messenger\Stamp\BusNameStamp",
  no supporting normalizer found`.
