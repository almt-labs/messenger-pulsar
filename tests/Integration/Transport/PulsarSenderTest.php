<?php

namespace App\Tests\Integration\Transport;

use AlmtLabs\MessengerPulsarBundle\Transport\Connection\Consumer\Consumer;
use AlmtLabs\MessengerPulsarBundle\Transport\Connection\Producer\ProducerFactory;
use AlmtLabs\MessengerPulsarBundle\Transport\PulsarSender;
use AlmtLabs\MessengerPulsarBundle\Transport\PulsarTransportFactory;
use AlmtLabs\MessengerPulsarBundle\Transport\Stamp\MessageKeyStamp;
use AlmtLabs\MessengerPulsarBundle\Transport\Stamp\MessageSequenceIdStamp;
use App\Message\SendPasswordResetEmail;
use PHPUnit\Framework\Attributes\CoversClass;
use Psr\Log\NullLogger;
use Symfony\Component\Messenger\Envelope;
use Symfony\Component\Messenger\Exception\TransportException;
use Symfony\Component\Messenger\Stamp\DelayStamp;
use Symfony\Component\Messenger\Stamp\TransportMessageIdStamp;
use Symfony\Component\Messenger\Transport\Serialization\Serializer;

/**
 * Sends with `PulsarSender` and checks what reached the broker with the raw client (`PulsarTestClient`), not through
 * `PulsarReceiver`.
 *
 * @phpstan-import-type PulsarConfig from PulsarTransportFactory
 */
#[CoversClass(PulsarSender::class)]
final class PulsarSenderTest extends PulsarIntegrationTestCase
{
    private Consumer $pulsarConsumer;

    protected function setUp(): void
    {
        parent::setUp();

        $this->pulsarConsumer = $this->pulsarClient->createConsumer($this->topic, self::SUBSCRIPTION);
    }

    public function testSendPublishesTheEncodedMessage(): void
    {
        $sender = $this->createSender();

        $sendPasswordResetEmail = new SendPasswordResetEmail('user@example.com');
        $envelope = new Envelope($sendPasswordResetEmail);

        $sentEnvelope = $sender->send($envelope);
        $pulsarMessage = $this->pulsarClient->receive($this->pulsarConsumer);

        /** @var array{body: string, headers: array<string, string>} $encodedEnvelope */
        $encodedEnvelope = Serializer::create()->encode($envelope);
        $sentMessageId = $sentEnvelope->last(TransportMessageIdStamp::class)?->getId();

        self::assertNotNull($sentMessageId);

        self::assertSame($sentMessageId, $pulsarMessage->getMessageId());
        self::assertSame($this->topic, $pulsarMessage->getTopic());
        self::assertSame($encodedEnvelope['body'], $pulsarMessage->getPayload());
        self::assertEquals(
            $encodedEnvelope['headers'],
            array_intersect_key($pulsarMessage->getProperties(), $encodedEnvelope['headers']),
        );
    }

    public function testMessageKeyStampSetsTheKeyOfTheMessage(): void
    {
        $sender = $this->createSender();

        $sendPasswordResetEmail = new SendPasswordResetEmail('user@example.com');

        $sentEnvelope = $sender->send(new Envelope($sendPasswordResetEmail, [new MessageKeyStamp('user-1')]));
        $pulsarMessage = $this->pulsarClient->receive($this->pulsarConsumer);

        $sentMessageId = $sentEnvelope->last(TransportMessageIdStamp::class)?->getId();

        self::assertNotNull($sentMessageId);

        self::assertSame($sentMessageId, $pulsarMessage->getMessageId());
        // the broker routes by this key (partitions, Key_Shared subscriptions), so the key reaching it is what the
        // sender is responsible for
        self::assertSame('user-1', $pulsarMessage->getPartitionKey());
    }

    public function testMessageSequenceIdStampDeduplicatesTheMessage(): void
    {
        $sender = $this->createSender();

        $sendPasswordResetEmail = new SendPasswordResetEmail('user@example.com');
        $envelope = new Envelope($sendPasswordResetEmail, [new MessageSequenceIdStamp(42)]);

        $sentEnvelope = $sender->send($envelope);

        try {
            // the namespace has deduplication enabled, so the broker discards a second message with the same
            // sequence ID from the same producer and returns an invalid message ID
            $sender->send($envelope);
            self::fail('A TransportException was expected for the duplicated sequence ID.');
        } catch (TransportException) {
        }

        $pulsarMessage = $this->pulsarClient->receive($this->pulsarConsumer);

        $sentMessageId = $sentEnvelope->last(TransportMessageIdStamp::class)?->getId();

        self::assertNotNull($sentMessageId);

        self::assertSame($sentMessageId, $pulsarMessage->getMessageId());
        self::assertSame([], $this->pulsarClient->receiveAll($this->pulsarConsumer));
    }

    public function testDelayStampDelaysTheDelivery(): void
    {
        $sender = $this->createSender();

        $sentAt = microtime(true);
        $delayedSentEnvelope = $sender->send(new Envelope(
            new SendPasswordResetEmail('delayed@example.com'),
            [new DelayStamp(self::DELAY_SECONDS * 1000)],
        ));
        $sentEnvelope = $sender->send(new Envelope(
            new SendPasswordResetEmail('user@example.com')
        ));

        $firstPulsarMessage = $this->pulsarClient->receive($this->pulsarConsumer);
        $secondPulsarMessage = $this->pulsarClient->receive($this->pulsarConsumer);
        $elapsedSeconds = microtime(true) - $sentAt;

        $delayedSentMessageId = $delayedSentEnvelope->last(TransportMessageIdStamp::class)?->getId();
        $sentMessageId = $sentEnvelope->last(TransportMessageIdStamp::class)?->getId();

        self::assertNotNull($delayedSentMessageId);
        self::assertNotNull($sentMessageId);

        // the message sent after the delayed one is received first, so the delayed one was held back
        self::assertSame($sentMessageId, $firstPulsarMessage->getMessageId());
        self::assertSame($delayedSentMessageId, $secondPulsarMessage->getMessageId());
        self::assertDelayed($elapsedSeconds);
    }

    public function testSendThrowsATransportExceptionWhenTheBrokerIsUnreachable(): void
    {
        $sender = $this->createSender(dsn: 'pulsar://pulsar:6651');

        $sendPasswordResetEmail = new SendPasswordResetEmail('user@example.com');

        $this->expectException(TransportException::class);

        $sender->send(new Envelope($sendPasswordResetEmail));
    }

    /**
     * Only the producer section is set, as in a producer-only transport.
     */
    private function createSender(?string $dsn = null): PulsarSender
    {
        /** @var PulsarConfig $options */
        $options = [
            'topic' => $this->topic,
            'connection' => $this->getConnectionConfig(),
            'producer' => [
                // creates the subscription with the producer, so messages sent before the first receive are kept
                'initial_subscription_name' => self::SUBSCRIPTION,
            ],
        ];

        return new PulsarSender(
            new ProducerFactory($dsn ?? $this->getDsn(), $options),
            new NullLogger(),
            Serializer::create(),
        );
    }
}
