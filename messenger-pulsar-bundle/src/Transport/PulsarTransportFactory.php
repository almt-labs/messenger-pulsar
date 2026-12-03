<?php

namespace AlmtLabs\MessengerPulsarBundle\Transport;

use AlmtLabs\MessengerPulsarBundle\Transport\Connection\Consumer\ConsumerFactory;
use AlmtLabs\MessengerPulsarBundle\Transport\Connection\Producer\ProducerFactory;
use AlmtLabs\MessengerPulsarBundle\Transport\Connection\Producer\RetryProducerFactory;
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
 * @phpstan-type PulsarRetryProducerConfig array{
 *     name?: string,
 *     compression_type?: string,
 *     initial_subscription_name?: string,
 * }
 * @phpstan-type PulsarConsumerConfig array{
 *     name?: string,
 *     topic?: string,
 *     topics?: list<string>,
 *     retry_topic_mode?: string,
 *     retry_producer?: PulsarRetryProducerConfig,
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
 * A transport that consumes sends its failed messages to their retry topic (chosen by `consumer.retry_topic_mode`) with
 * the settings of `consumer.retry_producer`, or with the client defaults without it. The `producer` section is only for
 * sending.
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
        $sender = new PulsarSender(
            new ProducerFactory($dsn, $options),
            $this->logger,
            $serializer,
        );

        $receiver = new PulsarReceiver(
            new ConsumerFactory($dsn, $options),
            new RetryProducerFactory($dsn, $options),
            $this->logger,
            $serializer,
        );

        // The sender and the receiver are both created here, but each one reads its config section and connects
        // only when Messenger calls one of its methods, so a transport can be used only to produce or only to consume.
        return new PulsarTransport($sender, $receiver);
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
