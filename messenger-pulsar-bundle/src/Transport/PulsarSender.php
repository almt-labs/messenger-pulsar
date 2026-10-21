<?php

namespace AlmtLabs\MessengerPulsarBundle\Transport;

use AlmtLabs\MessengerPulsarBundle\Transport\Connection\ProducerConnection;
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
    public function __construct(
        private readonly ProducerConnection $producerConnection,
        private readonly LoggerInterface $logger,
        private readonly SerializerInterface $serializer,
    ) {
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
            $topic = $this->producerConnection->getProducerTopic();
        } catch (OptionsException $exception) {
            throw new TransportException($exception->getMessage(), 0, $exception);
        }

        try {
            $messageId = $this->producerConnection->send(
                payload: $messagePayload,
                properties: $encoded['headers'],
                delaySeconds: $delaySeconds,
                sequenceId: $messageSequenceIdStamp?->getId(),
                key: $messageKeyStamp?->getKey(),
            );

            $this->logger->info('Message published.', [
                'id' => $messageId,
                'topic' => $topic,
                'class' => $messageClass,
                'payload' => $messagePayload,
            ]);

            return $envelope->with(new TransportMessageIdStamp($messageId));
        } catch (ConnectException|IOException|OptionsException|RuntimeException  $exception) {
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
}
