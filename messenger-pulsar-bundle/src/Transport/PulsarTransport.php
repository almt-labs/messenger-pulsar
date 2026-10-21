<?php

namespace AlmtLabs\MessengerPulsarBundle\Transport;

use AlmtLabs\MessengerPulsarBundle\Transport\Connection\ConsumerConnection;
use AlmtLabs\MessengerPulsarBundle\Transport\Connection\ProducerConnection;
use Psr\Log\LoggerInterface;
use Symfony\Component\Messenger\Envelope;
use Symfony\Component\Messenger\Transport\Receiver\ListableReceiverInterface;
use Symfony\Component\Messenger\Transport\Receiver\MessageCountAwareInterface;
use Symfony\Component\Messenger\Transport\Serialization\SerializerInterface;
use Symfony\Component\Messenger\Transport\TransportInterface;

final class PulsarTransport implements TransportInterface, ListableReceiverInterface, MessageCountAwareInterface
{
    private ?PulsarSender $sender = null;
    private ?PulsarReceiver $receiver = null;

    public function __construct(
        private readonly ConsumerConnection $consumerConnection,
        private readonly ProducerConnection $producerConnection,
        private readonly LoggerInterface $logger,
        private readonly SerializerInterface $serializer,
    ) {
    }

    public function send(Envelope $envelope): Envelope
    {
        return $this->getSender()->send($envelope);
    }

    public function get(): iterable
    {
        return $this->getReceiver()->get();
    }

    public function ack(Envelope $envelope): void
    {
        $this->getReceiver()->ack($envelope);
    }

    public function reject(Envelope $envelope): void
    {
        $this->getReceiver()->reject($envelope);
    }

    public function sendToRetry(Envelope $envelope): Envelope
    {
        return $this->getReceiver()->sendToRetry($envelope);
    }

    public function all(?int $limit = null): iterable
    {
        return $this->getReceiver()->all($limit);
    }

    public function find(mixed $id): ?Envelope
    {
        return $this->getReceiver()->find($id);
    }

    public function getMessageCount(): int
    {
        return $this->getReceiver()->getMessageCount();
    }

    private function getReceiver(): PulsarReceiver
    {
        return $this->receiver ??= new PulsarReceiver($this->consumerConnection, $this->logger, $this->serializer);
    }

    private function getSender(): PulsarSender
    {
        return $this->sender ??= new PulsarSender($this->producerConnection, $this->logger, $this->serializer);
    }
}
