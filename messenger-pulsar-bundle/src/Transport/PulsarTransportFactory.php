<?php

namespace AlmtLabs\MessengerPulsarBundle\Transport;

use AlmtLabs\MessengerPulsarBundle\Transport\Connection\ConsumerConnection;
use AlmtLabs\MessengerPulsarBundle\Transport\Connection\ProducerConnection;
use Psr\Log\LoggerInterface;
use Symfony\Component\Messenger\Transport\Serialization\SerializerInterface;
use Symfony\Component\Messenger\Transport\TransportFactoryInterface;
use Symfony\Component\Messenger\Transport\TransportInterface;

/**
 * @phpstan-type PulsarProducerConfig array{
 *     name?: string,
 *     topic?: string,
 *     compression_type?: string,
 *     initial_subscription_name?: string,
 * }
 * @phpstan-type PulsarConsumerConfig array{
 *     name?: string,
 *     topic?: string,
 *     topics?: list<string>,
 *     retry_topic?: string,
 *     receive_queue_size?: int,
 *     subscription?: array{
 *         name?: string,
 *         type?: string,
 *         initial_position?: string,
 *     },
 *     reconnect_policy?: array{
 *         status?: bool,
 *         interval?: int,
 *         limit?: int,
 *     },
 * }
 * @phpstan-type PulsarConfig array{
 *     topic?: string,
 *     connection?: array{
 *         connect_timeout?: int,
 *         jwt_token?: string,
 *         proxy_url?: string,
 *         tls?: array{
 *             cert?: string,
 *             key?: string,
 *             cacert?: string,
 *             verify_peer?: bool,
 *             verify_host?: bool,
 *         },
 *     },
 *     producer?: PulsarProducerConfig,
 *     consumer?: PulsarConsumerConfig,
 * }
 *
 * @implements TransportFactoryInterface<PulsarTransport>
 */
final class PulsarTransportFactory implements TransportFactoryInterface
{
    public function __construct(
        private readonly LoggerInterface $logger,
    ) {
    }

    /**
     * @param PulsarConfig $options
     */
    public function createTransport(
        #[\SensitiveParameter]
        string $dsn,
        array $options,
        SerializerInterface $serializer,
    ): TransportInterface {
        $consumerConnection = new ConsumerConnection($this->logger, $dsn, $options);
        $producerConnection = new ProducerConnection($this->logger, $dsn, $options);

        return new PulsarTransport($consumerConnection, $producerConnection, $this->logger, $serializer);
    }

    /**
     * @param PulsarConfig $options
     */
    public function supports(#[\SensitiveParameter] string $dsn, array $options): bool
    {
        return str_starts_with($dsn, 'pulsar://')
            || str_starts_with($dsn, 'pulsar+ssl://');
    }
}
