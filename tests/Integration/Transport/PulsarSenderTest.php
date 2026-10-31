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
use Pulsar\Authentication\Jwt;
use Pulsar\ConsumerOptions;
use Pulsar\Exception\MessageNotFound;
use Pulsar\Message;
use Pulsar\Proto\CommandSubscribe\InitialPosition;
use Pulsar\SubscriptionType;
use Symfony\Component\Messenger\Envelope;
use Symfony\Component\Messenger\Exception\TransportException;
use Symfony\Component\Messenger\Stamp\DelayStamp;
use Symfony\Component\Messenger\Stamp\TransportMessageIdStamp;
use Symfony\Component\Messenger\Transport\Serialization\Serializer;

/**
 * Sends with `PulsarSender` and checks what reached the broker with the bundle's `Consumer`, used directly
 * and not through `PulsarReceiver`.
 *
 * @phpstan-import-type PulsarConfig from PulsarTransportFactory
 */
#[CoversClass(PulsarSender::class)]
final class PulsarSenderTest extends PulsarIntegrationTestCase
{
    // enough messages that a subscription that doesn't route by key would spread them over both consumers
    private const KEYED_MESSAGE_COUNT = 10;

    // a subscription can't mix types, and the consumer created in setUp() already holds SUBSCRIPTION as Shared
    private const KEY_SHARED_SUBSCRIPTION = 'integration-test-key-shared';

    private Consumer $pulsarConsumer;

    protected function setUp(): void
    {
        parent::setUp();

        $this->pulsarConsumer = $this->createPulsarConsumer();
    }

    public function testSendPublishesTheEncodedMessage(): void
    {
        $sender = $this->createSender();

        $sendPasswordResetEmail = new SendPasswordResetEmail('user@example.com');
        $envelope = new Envelope($sendPasswordResetEmail);

        $sentEnvelope = $sender->send($envelope);
        $pulsarMessage = $this->receivePulsarMessage();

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

    public function testMessageKeyStampSendsTheMessagesWithTheSameKeyToOneKeySharedConsumer(): void
    {
        $sender = $this->createSender();
        $firstPulsarConsumer = $this->createPulsarConsumer(
            SubscriptionType::Key_Shared,
            self::KEY_SHARED_SUBSCRIPTION,
        );
        $secondPulsarConsumer = $this->createPulsarConsumer(
            SubscriptionType::Key_Shared,
            self::KEY_SHARED_SUBSCRIPTION,
        );
        // both consumers must be able to get messages before the send, or the broker sends all of them to the only
        // consumer that can, whatever the subscription type
        $this->startReceiving($firstPulsarConsumer);
        $this->startReceiving($secondPulsarConsumer);

        $sendPasswordResetEmail = new SendPasswordResetEmail('user@example.com');

        $sentMessageIds = [];
        for ($i = 0; $i < self::KEYED_MESSAGE_COUNT; ++$i) {
            $sentEnvelope = $sender->send(new Envelope($sendPasswordResetEmail, [new MessageKeyStamp('user-1')]));
            $sentMessageIds[] = $sentEnvelope->last(TransportMessageIdStamp::class)?->getId();
        }
        $firstPulsarMessages = $this->receiveAllPulsarMessages($firstPulsarConsumer);
        $secondPulsarMessages = $this->receiveAllPulsarMessages($secondPulsarConsumer);

        $pulsarMessages = [...$firstPulsarMessages, ...$secondPulsarMessages];
        $receivedMessageIds = array_map(
            static fn (Message $message): string => $message->getMessageId(),
            $pulsarMessages,
        );
        $partitionKeys = array_map(
            static fn (Message $message): ?string => $message->getPartitionKey(),
            $pulsarMessages,
        );

        self::assertTrue(
            [] === $firstPulsarMessages || [] === $secondPulsarMessages,
            'Both consumers received messages with the same key.',
        );
        // all the messages went to one consumer, in the order they were sent
        self::assertSame($sentMessageIds, $receivedMessageIds);
        self::assertSame(array_fill(0, self::KEYED_MESSAGE_COUNT, 'user-1'), $partitionKeys);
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

        $pulsarMessage = $this->receivePulsarMessage();

        $sentMessageId = $sentEnvelope->last(TransportMessageIdStamp::class)?->getId();

        self::assertNotNull($sentMessageId);

        self::assertSame($sentMessageId, $pulsarMessage->getMessageId());
        $this->assertNoPulsarMessage();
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

        $firstPulsarMessage = $this->receivePulsarMessage();
        $secondPulsarMessage = $this->receivePulsarMessage();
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
            'connection' => self::getConnectionConfig(),
            'producer' => [
                // creates the subscription with the producer, so messages sent before the first receive are kept
                'initial_subscription_name' => self::SUBSCRIPTION,
            ],
        ];

        return new PulsarSender(
            new ProducerFactory($dsn ?? self::getDsn(), $options),
            new NullLogger(),
            Serializer::create(),
        );
    }

    private function createPulsarConsumer(
        int $subscriptionType = SubscriptionType::Shared,
        string $subscription = self::SUBSCRIPTION,
    ): Consumer {
        $consumerOptions = new ConsumerOptions();
        $consumerOptions->setAuthentication(new Jwt(self::getToken()));
        $consumerOptions->setTopic($this->topic);
        $consumerOptions->setSubscription($subscription);
        $consumerOptions->setSubscriptionType($subscriptionType);
        $consumerOptions->setSubscriptionInitialPosition(InitialPosition::Earliest());

        $consumer = new Consumer(self::getDsn(), $consumerOptions);
        $consumer->connect();

        return $consumer;
    }

    private function receivePulsarMessage(): Message
    {
        $deadline = microtime(true) + self::RECEIVE_TIMEOUT_SECONDS;

        do {
            try {
                return $this->pulsarConsumer->receive(false);
            } catch (MessageNotFound) {
                // no message yet, or a frame that isn't a message (for example a pong), so try again
            }
        } while (microtime(true) < $deadline);

        $this->failReceiveTimeout();
    }

    /**
     * The consumer asks the broker for messages (sends its flow permits) only in `receive()`, so this receives once.
     */
    private function startReceiving(Consumer $consumer): void
    {
        try {
            $consumer->receive(false);
            self::fail('No message was expected before the first send.');
        } catch (MessageNotFound) {
            // nothing was sent yet
        }
    }

    /**
     * Receives until no message comes for 3 seconds.
     *
     * @return list<Message>
     */
    private function receiveAllPulsarMessages(Consumer $consumer): array
    {
        $messages = [];
        $deadline = microtime(true) + 3;

        do {
            try {
                $messages[] = $consumer->receive(false);
                $deadline = microtime(true) + 3;
            } catch (MessageNotFound) {
                // no message, or a frame that isn't a message, so keep waiting until the deadline
            }
        } while (microtime(true) < $deadline);

        return $messages;
    }

    private function assertNoPulsarMessage(int $seconds = 3): void
    {
        $deadline = microtime(true) + $seconds;

        do {
            try {
                $message = $this->pulsarConsumer->receive(false);

                self::fail(sprintf('Unexpected message "%s" received.', $message->getMessageId()));
            } catch (MessageNotFound) {
                // no message, or a frame that isn't a message, so keep waiting until the deadline
            }
        } while (microtime(true) < $deadline);

        $this->addToAssertionCount(1);
    }
}
