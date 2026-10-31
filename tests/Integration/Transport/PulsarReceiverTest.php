<?php

namespace App\Tests\Integration\Transport;

use AlmtLabs\MessengerPulsarBundle\Transport\Connection\Consumer\ConsumerFactory;
use AlmtLabs\MessengerPulsarBundle\Transport\PulsarReceiver;
use AlmtLabs\MessengerPulsarBundle\Transport\PulsarTransportFactory;
use AlmtLabs\MessengerPulsarBundle\Transport\Stamp\PulsarReceivedStamp;
use App\Message\SendPasswordResetEmail;
use PHPUnit\Framework\Attributes\CoversClass;
use Psr\Log\NullLogger;
use Pulsar\Authentication\Jwt;
use Pulsar\MessageOptions;
use Pulsar\Producer;
use Pulsar\ProducerOptions;
use Symfony\Component\Messenger\Envelope;
use Symfony\Component\Messenger\Exception\MessageDecodingFailedException;
use Symfony\Component\Messenger\Stamp\DelayStamp;
use Symfony\Component\Messenger\Stamp\RedeliveryStamp;
use Symfony\Component\Messenger\Stamp\TransportMessageIdStamp;
use Symfony\Component\Messenger\Transport\Serialization\Serializer;

/**
 * Publishes with the client library's own producer and receives with `PulsarReceiver`.
 *
 * @phpstan-import-type PulsarConfig from PulsarTransportFactory
 * @phpstan-import-type PulsarConsumerConfig from PulsarTransportFactory
 */
#[CoversClass(PulsarReceiver::class)]
final class PulsarReceiverTest extends PulsarIntegrationTestCase
{
    private Producer $pulsarProducer;

    protected function setUp(): void
    {
        parent::setUp();

        $this->pulsarProducer = $this->createPulsarProducer();
    }

    public function testGetReturnsTheDecodedEnvelope(): void
    {
        $receiver = $this->createReceiver();

        $sendPasswordResetEmail = new SendPasswordResetEmail('user@example.com');

        $publishedMessageId = $this->publish($sendPasswordResetEmail);
        $receivedEnvelope = $this->receive($receiver);

        $receivedMessageId = $receivedEnvelope->last(TransportMessageIdStamp::class)?->getId();
        $pulsarMessage = $receivedEnvelope->last(PulsarReceivedStamp::class)?->getMessage();

        self::assertNotNull($receivedMessageId);
        self::assertNotNull($pulsarMessage);

        self::assertSame($publishedMessageId, $receivedMessageId);
        self::assertSame($publishedMessageId, $pulsarMessage->getMessageId());
        self::assertSame($this->topic, $pulsarMessage->getTopic());
        self::assertEquals($sendPasswordResetEmail, $receivedEnvelope->getMessage());
    }

    public function testAckedMessageIsNotDeliveredAgain(): void
    {
        $receiver = $this->createReceiver();

        $sendPasswordResetEmail = new SendPasswordResetEmail('user@example.com');

        $this->publish($sendPasswordResetEmail);
        $receivedEnvelope = $this->receive($receiver);
        $receiver->ack($receivedEnvelope);
        unset($receiver); // closes the consumer

        $this->assertNoEnvelope($this->createReceiver());
    }

    public function testRejectedMessageIsNotDeliveredAgain(): void
    {
        $receiver = $this->createReceiver();

        $sendPasswordResetEmail = new SendPasswordResetEmail('user@example.com');

        $this->publish($sendPasswordResetEmail);
        $receivedEnvelope = $this->receive($receiver);
        $receiver->reject($receivedEnvelope);
        unset($receiver); // closes the consumer

        $this->assertNoEnvelope($this->createReceiver());
    }

    public function testUnacknowledgedMessageIsDeliveredAgainToTheNextConsumer(): void
    {
        $receiver = $this->createReceiver();

        $sendPasswordResetEmail = new SendPasswordResetEmail('user@example.com');

        $publishedMessageId = $this->publish($sendPasswordResetEmail);
        $this->receive($receiver);
        unset($receiver); // closes the consumer without acknowledging the message

        $redeliveredEnvelope = $this->receive($this->createReceiver());

        $redeliveredMessageId = $redeliveredEnvelope->last(TransportMessageIdStamp::class)?->getId();

        self::assertNotNull($redeliveredMessageId);

        self::assertSame($publishedMessageId, $redeliveredMessageId);
        self::assertEquals($sendPasswordResetEmail, $redeliveredEnvelope->getMessage());
    }

    public function testUndecodableMessageIsRejected(): void
    {
        $receiver = $this->createReceiver();

        // no "type" property, so the serializer can't decode it
        $this->pulsarProducer->send('not a message');

        try {
            $this->receive($receiver);
            self::fail('A MessageDecodingFailedException was expected.');
        } catch (MessageDecodingFailedException) {
        }
        unset($receiver); // closes the consumer

        $this->assertNoEnvelope($this->createReceiver());
    }

    public function testSendToRetryWithDerivedRetryTopicDeliversTheMessageFromTheRetryTopic(): void
    {
        $receiver = $this->createReceiver();

        $sendPasswordResetEmail = new SendPasswordResetEmail('user@example.com');

        $publishedMessageId = $this->publish($sendPasswordResetEmail);
        $failedEnvelope = $this->receive($receiver);
        $receiver->sendToRetry($failedEnvelope->with(new RedeliveryStamp(1)));
        $receiver->ack($failedEnvelope);
        $retriedEnvelope = $this->receive($receiver);

        $retriedPulsarMessage = $retriedEnvelope->last(PulsarReceivedStamp::class)?->getMessage();

        self::assertNotNull($retriedPulsarMessage);

        self::assertSame($this->getDerivedRetryTopic(), $retriedPulsarMessage->getTopic());
        self::assertSame($publishedMessageId, $retriedPulsarMessage->getProperties()['original-message-id'] ?? null);
        self::assertSame(1, $retriedEnvelope->last(RedeliveryStamp::class)?->getRetryCount());
        self::assertEquals($sendPasswordResetEmail, $retriedEnvelope->getMessage());
    }

    public function testMessageFailingAgainStaysOnTheSameRetryTopicAndKeepsTheOriginalMessageId(): void
    {
        $receiver = $this->createReceiver();

        $sendPasswordResetEmail = new SendPasswordResetEmail('user@example.com');

        $originalMessageId = $this->publish($sendPasswordResetEmail);
        $failedEnvelope = $this->receive($receiver);
        $receiver->sendToRetry($failedEnvelope->with(new RedeliveryStamp(1)));
        $receiver->ack($failedEnvelope);
        $failedAgainEnvelope = $this->receive($receiver);
        $receiver->sendToRetry($failedAgainEnvelope->with(new RedeliveryStamp(2)));
        $receiver->ack($failedAgainEnvelope);
        $retriedEnvelope = $this->receive($receiver);

        $retriedPulsarMessage = $retriedEnvelope->last(PulsarReceivedStamp::class)?->getMessage();

        self::assertNotNull($retriedPulsarMessage);

        self::assertSame($this->getDerivedRetryTopic(), $retriedPulsarMessage->getTopic());
        self::assertSame($originalMessageId, $retriedPulsarMessage->getProperties()['original-message-id'] ?? null);
        self::assertSame(2, $retriedEnvelope->last(RedeliveryStamp::class)?->getRetryCount());
        self::assertEquals($sendPasswordResetEmail, $retriedEnvelope->getMessage());
    }

    public function testSendToRetryWithSameRetryTopicDeliversTheMessageFromTheOriginalTopic(): void
    {
        $receiver = $this->createReceiver(['retry_topic' => 'same']);

        $sendPasswordResetEmail = new SendPasswordResetEmail('user@example.com');

        $this->publish($sendPasswordResetEmail);
        $failedEnvelope = $this->receive($receiver);
        $receiver->sendToRetry($failedEnvelope->with(new RedeliveryStamp(1)));
        $receiver->ack($failedEnvelope);
        $retriedEnvelope = $this->receive($receiver);

        $retriedPulsarMessage = $retriedEnvelope->last(PulsarReceivedStamp::class)?->getMessage();

        self::assertNotNull($retriedPulsarMessage);

        self::assertSame($this->topic, $retriedPulsarMessage->getTopic());
        self::assertSame(1, $retriedEnvelope->last(RedeliveryStamp::class)?->getRetryCount());
        self::assertEquals($sendPasswordResetEmail, $retriedEnvelope->getMessage());
    }

    public function testSendToRetryDelaysTheRetriedMessage(): void
    {
        $receiver = $this->createReceiver();

        $sendPasswordResetEmail = new SendPasswordResetEmail('user@example.com');

        $this->publish($sendPasswordResetEmail);
        $failedEnvelope = $this->receive($receiver);
        $retriedAt = microtime(true);
        $receiver->sendToRetry($failedEnvelope->with(
            new RedeliveryStamp(1),
            new DelayStamp(self::DELAY_SECONDS * 1000),
        ));
        $receiver->ack($failedEnvelope);
        $retriedEnvelope = $this->receive($receiver);
        $elapsedSeconds = microtime(true) - $retriedAt;

        $retriedPulsarMessage = $retriedEnvelope->last(PulsarReceivedStamp::class)?->getMessage();

        self::assertNotNull($retriedPulsarMessage);

        self::assertSame($this->getDerivedRetryTopic(), $retriedPulsarMessage->getTopic());
        self::assertEquals($sendPasswordResetEmail, $retriedEnvelope->getMessage());
        self::assertDelayed($elapsedSeconds);
    }

    public function testFindReturnsTheUnackedMessageWithTheGivenId(): void
    {
        $receiver = $this->createReceiver();

        $sendPasswordResetEmails = $this->getSendPasswordResetEmails();

        $publishedMessageIds['first'] = $this->publish($sendPasswordResetEmails['first']);
        $publishedMessageIds['second'] = $this->publish($sendPasswordResetEmails['second']);
        $publishedMessageIds['third'] = $this->publish($sendPasswordResetEmails['third']);

        $foundEnvelope = $receiver->find($publishedMessageIds['second']);

        self::assertNotNull($foundEnvelope);

        self::assertSame(
            $publishedMessageIds['second'],
            $foundEnvelope->last(TransportMessageIdStamp::class)?->getId()
        );
        self::assertEquals($sendPasswordResetEmails['second'], $foundEnvelope->getMessage());

        $receiver->ack($foundEnvelope);

        self::assertNull($receiver->find($publishedMessageIds['second']));
    }

    public function testAllReturnsTheUnackedMessagesInOrder(): void
    {
        $receiver = $this->createReceiver();

        $sendPasswordResetEmails = $this->getSendPasswordResetEmails();

        $publishedMessageIds['first'] = $this->publish($sendPasswordResetEmails['first']);
        $publishedMessageIds['second'] = $this->publish($sendPasswordResetEmails['second']);
        $publishedMessageIds['third'] = $this->publish($sendPasswordResetEmails['third']);

        self::assertSame(
            array_values($publishedMessageIds),
            $this->getMessageIds($receiver->all())
        );

        self::assertSame(
            [$publishedMessageIds['first'], $publishedMessageIds['second']],
            $this->getMessageIds($receiver->all(2))
        );

        self::assertSame(
            [$publishedMessageIds['first']],
            $this->getMessageIds($receiver->all(1))
        );
    }

    public function testAllDoesNotReturnsAckedMessages(): void
    {
        $receiver = $this->createReceiver();

        $sendPasswordResetEmails = $this->getSendPasswordResetEmails();

        $publishedMessageIds['first'] = $this->publish($sendPasswordResetEmails['first']);
        $publishedMessageIds['second'] = $this->publish($sendPasswordResetEmails['second']);
        $publishedMessageIds['third'] = $this->publish($sendPasswordResetEmails['third']);

        $receiver->ack($this->findEnvelope($receiver, $publishedMessageIds['second']));

        self::assertSame(
            [$publishedMessageIds['first'], $publishedMessageIds['third']],
            $this->getMessageIds($receiver->all())
        );

        $receiver->ack($this->findEnvelope($receiver, $publishedMessageIds['first']));

        self::assertSame(
            [$publishedMessageIds['third']],
            $this->getMessageIds($receiver->all())
        );

        $receiver->ack($this->findEnvelope($receiver, $publishedMessageIds['third']));

        self::assertEmpty($this->getMessageIds($receiver->all()));
    }

    public function testAllDoesNotReturnsRejectedMessages(): void
    {
        $receiver = $this->createReceiver();

        $sendPasswordResetEmails = $this->getSendPasswordResetEmails();

        $publishedMessageIds['first'] = $this->publish($sendPasswordResetEmails['first']);
        $publishedMessageIds['second'] = $this->publish($sendPasswordResetEmails['second']);
        $publishedMessageIds['third'] = $this->publish($sendPasswordResetEmails['third']);

        $receiver->reject($this->findEnvelope($receiver, $publishedMessageIds['second']));

        self::assertSame(
            [$publishedMessageIds['first'], $publishedMessageIds['third']],
            $this->getMessageIds($receiver->all())
        );

        $receiver->reject($this->findEnvelope($receiver, $publishedMessageIds['first']));

        self::assertSame(
            [$publishedMessageIds['third']],
            $this->getMessageIds($receiver->all())
        );

        $receiver->reject($this->findEnvelope($receiver, $publishedMessageIds['third']));

        self::assertEmpty($this->getMessageIds($receiver->all()));
    }

    public function testGetMessageCountReturnsTheNumberOfUnackedMessages(): void
    {
        $receiver = $this->createReceiver();

        $sendPasswordResetEmails = $this->getSendPasswordResetEmails();

        $publishedMessageIds['first'] = $this->publish($sendPasswordResetEmails['first']);
        $publishedMessageIds['second'] = $this->publish($sendPasswordResetEmails['second']);
        $publishedMessageIds['third'] = $this->publish($sendPasswordResetEmails['third']);

        self::assertSame(3, $receiver->getMessageCount());

        $receiver->ack($this->findEnvelope($receiver, $publishedMessageIds['second']));

        self::assertSame(2, $receiver->getMessageCount());

        $receiver->reject($this->findEnvelope($receiver, $publishedMessageIds['first']));

        self::assertSame(1, $receiver->getMessageCount());

        $receiver->ack($this->findEnvelope($receiver, $publishedMessageIds['third']));

        self::assertSame(0, $receiver->getMessageCount());
    }

    /**
     * Only the consumer section is set, as in a consumer-only transport.
     *
     * @param PulsarConsumerConfig $consumerConfig merged into the consumer section
     */
    private function createReceiver(array $consumerConfig = []): PulsarReceiver
    {
        /** @var PulsarConfig $options */
        $options = [
            'topic' => $this->topic,
            'connection' => self::getConnectionConfig(),
            'consumer' => [
                'subscription' => [
                    'name' => self::SUBSCRIPTION,
                    'type' => 'Shared',
                    'initial_position' => 'Earliest',
                ],
                ...$consumerConfig,
            ],
        ];

        return new PulsarReceiver(
            new ConsumerFactory(self::getDsn(), $options),
            new NullLogger(),
            Serializer::create(),
        );
    }

    private function createPulsarProducer(): Producer
    {
        $producerOptions = new ProducerOptions();
        $producerOptions->setAuthentication(new Jwt(self::getToken()));
        $producerOptions->setTopic($this->topic);
        // creates the subscription with the producer, so messages sent before the first receive are kept
        $producerOptions->setInitialSubscriptionName(self::SUBSCRIPTION);

        $producer = new Producer(self::getDsn(), $producerOptions);
        $producer->connect();

        return $producer;
    }

    /**
     * Publishes the message the way `PulsarSender` does: the encoded body as the payload and the encoded headers
     * as the message properties.
     */
    private function publish(SendPasswordResetEmail $sendPasswordResetEmail): string
    {
        /** @var array{body: string, headers: array<string, string>} $encodedEnvelope */
        $encodedEnvelope = Serializer::create()->encode(new Envelope($sendPasswordResetEmail));

        return $this->pulsarProducer->send($encodedEnvelope['body'], [
            MessageOptions::PROPERTIES => $encodedEnvelope['headers'],
        ]);
    }

    private function receive(PulsarReceiver $receiver): Envelope
    {
        $deadline = microtime(true) + self::RECEIVE_TIMEOUT_SECONDS;

        do {
            foreach ($receiver->get() as $envelope) {
                return $envelope;
            }
        } while (microtime(true) < $deadline);

        $this->failReceiveTimeout();
    }

    private function assertNoEnvelope(PulsarReceiver $receiver, int $seconds = 3): void
    {
        $deadline = microtime(true) + $seconds;

        do {
            foreach ($receiver->get() as $envelope) {
                self::fail(sprintf(
                    'Unexpected message %s received.',
                    var_export($envelope->last(TransportMessageIdStamp::class)?->getId(), true),
                ));
            }
        } while (microtime(true) < $deadline);

        $this->addToAssertionCount(1);
    }

    /**
     * @return array{first: SendPasswordResetEmail, second: SendPasswordResetEmail, third: SendPasswordResetEmail}
     */
    private function getSendPasswordResetEmails(): array
    {
        return [
            'first' => new SendPasswordResetEmail('first@example.com'),
            'second' => new SendPasswordResetEmail('second@example.com'),
            'third' => new SendPasswordResetEmail('third@example.com'),
        ];
    }

    private function findEnvelope(PulsarReceiver $receiver, string $messageId): Envelope
    {
        $envelope = $receiver->find($messageId);

        self::assertNotNull($envelope, sprintf('No message "%s" found.', $messageId));

        return $envelope;
    }

    /**
     * @param iterable<Envelope> $envelopes
     *
     * @return list<mixed>
     */
    private function getMessageIds(iterable $envelopes): array
    {
        $messageIds = [];
        foreach ($envelopes as $envelope) {
            $messageIds[] = $envelope->last(TransportMessageIdStamp::class)?->getId();
        }

        return $messageIds;
    }

    private function getDerivedRetryTopic(): string
    {
        return sprintf('%s-%s-retry', $this->topic, self::SUBSCRIPTION);
    }
}
