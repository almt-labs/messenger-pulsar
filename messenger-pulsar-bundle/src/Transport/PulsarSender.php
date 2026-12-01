<?php

namespace AlmtLabs\MessengerPulsarBundle\Transport;

use AlmtLabs\MessengerPulsarBundle\Transport\Connection\Producer\ProducerConnection;
use AlmtLabs\MessengerPulsarBundle\Transport\Connection\Producer\ProducerFactory;
use AlmtLabs\MessengerPulsarBundle\Transport\Stamp\MessageKeyStamp;
use AlmtLabs\MessengerPulsarBundle\Transport\Stamp\MessageSequenceIdStamp;
use Psr\Log\LoggerInterface;
use Pulsar\Exception\ConnectException;
use Pulsar\Exception\IOException;
use Pulsar\Exception\OptionsException;
use Pulsar\Exception\RuntimeException;
use Symfony\Component\Messenger\Envelope;
use Symfony\Component\Messenger\Exception\TransportException;
use Symfony\Component\Messenger\Stamp\DelayStamp;
use Symfony\Component\Messenger\Stamp\TransportMessageIdStamp;
use Symfony\Component\Messenger\Transport\Sender\SenderInterface;
use Symfony\Component\Messenger\Transport\Serialization\SerializerInterface;

final class PulsarSender implements SenderInterface
{
    private const MAX_RETRIES = 3;

    private ?ProducerConnection $producerConnection = null;

    public function __construct(
        private readonly ProducerFactory $producerFactory,
        private readonly LoggerInterface $logger,
        private readonly SerializerInterface $serializer,
    ) {
    }

    /**
     * Closes the current connection, if any, so the next method call creates a new one.
     */
    public function close()
    {
        $this->producerConnection?->close();
        $this->producerConnection = null;
    }

    /**
     * Sends the given envelope.
     *
     * The sender can read different stamps for transport configuration,
     * like delivery delay.
     *
     * If applicable, the returned Envelope should contain a TransportMessageIdStamp.
     *
     * @throws TransportException
     */
    public function send(Envelope $envelope): Envelope
    {
        /**
         * @var array{body: string, headers: array<string, string>} $encoded
         */
        $encoded = $this->serializer->encode($envelope);
        $messageClass = $encoded['headers']['type'];
        $messagePayload = $encoded['body'];

        $delayStamp = $envelope->last(DelayStamp::class);
        $delaySeconds = $delayStamp?->getDelay() ? (int) ceil($delayStamp->getDelay() / 1000) : null;

        $messageSequenceIdStamp = $envelope->last(MessageSequenceIdStamp::class);
        $messageKeyStamp = $envelope->last(MessageKeyStamp::class);

        try {
            $topic = $this->producerFactory->getTopic();
        } catch (OptionsException $exception) {
            throw new TransportException($exception->getMessage(), 0, $exception);
        }

        try {
            $messageId = $this->withConnectionExceptionRetry(
                $topic,
                fn (): string => $this->getProducerConnection()->send(
                    payload: $messagePayload,
                    properties: $encoded['headers'],
                    delaySeconds: $delaySeconds,
                    sequenceId: $messageSequenceIdStamp?->getId(),
                    key: $messageKeyStamp?->getKey(),
                ),
            );

            $this->logger->info('Message published.', [
                'id' => $messageId,
                'topic' => $topic,
                'class' => $messageClass,
                'payload' => $messagePayload,
            ]);

            return $envelope->with(new TransportMessageIdStamp($messageId));
        } catch (ConnectException|IOException|OptionsException|RuntimeException  $exception) {
            // the client may be left in a broken state (e.g. no handshake);
            // the next method call creates a new connection
            $this->close();

            // Use ALERT because a publish failure prevents the application from delivering
            // the message and requires immediate operational attention.
            $this->logger->alert(
                'Failed to publish message.',
                [
                    'topic' => $topic,
                    'class' => $messageClass,
                    'payload' => $messagePayload,
                    'exception' => $exception,
                ]
            );

            // SenderInterface does not explicitly declare TransportException.
            // However, Symfony transports such as AMQP wrap transport-level failures
            // in TransportException to avoid leaking implementation-specific exceptions.
            throw new TransportException($exception->getMessage(), 0, $exception);
        }
    }

    /**
     * Same strategy as the Symfony AMQP transport: on a connection error (socket closed by the broker, EOF, broker
     * restarting...) it drops the producer connection and tries again with a new one, up to `MAX_RETRIES` times.
     * The callable creates the connection lazily, so a failed first connection is retried too.
     *
     * A send can fail after the broker has stored the message, so a retry may publish it twice. The broker drops
     * the copy only when the message has a sequence id (`MessageSequenceIdStamp`) and deduplication is enabled.
     *
     * @template T
     *
     * @param callable(): T $callable
     *
     * @return T
     *
     * @throws ConnectException
     * @throws IOException
     * @throws OptionsException
     */
    private function withConnectionExceptionRetry(string $topic, callable $callable): mixed
    {
        $retries = 0;

        while (true) {
            try {
                return $callable();
            } catch (ConnectException|IOException $exception) {
                // IOException: the existing socket is stale (e.g. closed by the broker while idle).
                // ConnectException: opening the socket failed, including the reconnect done by the
                // next attempt, so a broker that is briefly unavailable is retried with backoff.
                if (++$retries > self::MAX_RETRIES) {
                    throw $exception;
                }

                $delayMs = $this->getRetryDelayMs($retries);

                $this->logger->warning('Pulsar producer connection lost, retrying.', [
                    'topic' => $topic,
                    'producer' => $this->producerFactory->getName(),
                    'attempt' => $retries,
                    'delay_ms' => $delayMs,
                    'exception' => $exception,
                ]);

                $this->close();

                if ($delayMs > 0) {
                    usleep($delayMs * 1000);
                }
            }
        }
    }

    /**
     * The first retry is immediate: the common case is the broker having closed an idle connection, and
     * reconnecting fixes it right away. The following ones use exponential backoff with jitter (~500ms, ~1s),
     * giving the broker time to release the old producer (fixed name) or finish restarting.
     */
    private function getRetryDelayMs(int $retry): int
    {
        if ($retry <= 1) {
            return 0;
        }

        $baseMs = 500 * (2 ** ($retry - 2));

        return $baseMs + random_int(0, intdiv($baseMs, 5));
    }

    /**
     * Creates the connection on the first call, inside the try/catch of the calling method, so a connection or config
     * error is logged and turned into a TransportException like any other receive failure.
     *
     * @throws ConnectException
     * @throws IOException
     * @throws OptionsException
     * @throws RuntimeException
     */
    private function getProducerConnection(): ProducerConnection
    {
        if (null === $this->producerConnection) {
            $producer = $this->producerFactory->create();
            $producerName = $this->producerFactory->getName();

            $this->producerConnection = new ProducerConnection($this->logger, $producer, $producerName);

            $this->logger->debug('Producer connection established.', [
                'producer' => $producerName,
            ]);
        }

        return $this->producerConnection;
    }
}
