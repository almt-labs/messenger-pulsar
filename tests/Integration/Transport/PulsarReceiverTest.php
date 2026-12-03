<?php

namespace App\Tests\Integration\Transport;

use AlmtLabs\MessengerPulsarBundle\Transport\Connection\Consumer\ConsumerFactory;
use AlmtLabs\MessengerPulsarBundle\Transport\Connection\Producer\RetryProducerFactory;
use AlmtLabs\MessengerPulsarBundle\Transport\PulsarReceiver;
use AlmtLabs\MessengerPulsarBundle\Transport\PulsarTransportFactory;
use AlmtLabs\MessengerPulsarBundle\Transport\Stamp\MessageKeyStamp;
use AlmtLabs\MessengerPulsarBundle\Transport\Stamp\PulsarReceivedStamp;
use App\Message\SendPasswordResetEmail;
use PHPUnit\Framework\Attributes\CoversClass;
use Psr\Log\NullLogger;
use Pulsar\Producer;
use Symfony\Component\Messenger\Envelope;
use Symfony\Component\Messenger\Exception\MessageDecodingFailedException;
use Symfony\Component\Messenger\Stamp\DelayStamp;
use Symfony\Component\Messenger\Stamp\RedeliveryStamp;
use Symfony\Component\Messenger\Stamp\TransportMessageIdStamp;
use Symfony\Component\Messenger\Transport\Serialization\Serializer;

/**
 * Publishes with the raw client (`PulsarTestClient`) and receives with `PulsarReceiver`.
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

        // creates the subscription with the producer, so messages sent before the first receive are kept
        $this->pulsarProducer = $this->pulsarClient->createProducer($this->topic, self::SUBSCRIPTION);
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

    /**
     * Messenger's worker calls get() in a loop and expects it to return at once when there is nothing to handle.
     */
    public function testGetReturnsNothingWithoutWaitingWhenTheTopicIsEmpty(): void
    {
        $receiver = $this->createReceiver();

        $start = microtime(true);
        $envelopes = [...$receiver->get()];
        $elapsedSeconds = microtime(true) - $start;

        self::assertSame([], $envelopes);
        self::assertLessThan(self::RECEIVE_TIMEOUT_SECONDS, $elapsedSeconds);
    }

    public function testAckedMessageIsNotDeliveredAgain(): void
    {
        $receiver = $this->createReceiver();

        $sendPasswordResetEmail = new SendPasswordResetEmail('user@example.com');

        $this->publish($sendPasswordResetEmail);
        $receivedEnvelope = $this->receive($receiver);
        $receiver->ack($receivedEnvelope);

        $receiver->close();

        $this->assertNoEnvelope($this->createReceiver());
    }

    public function testRejectedMessageIsNotDeliveredAgain(): void
    {
        $receiver = $this->createReceiver();

        $sendPasswordResetEmail = new SendPasswordResetEmail('user@example.com');

        $this->publish($sendPasswordResetEmail);
        $receivedEnvelope = $this->receive($receiver);
        $receiver->reject($receivedEnvelope);

        $receiver->close();

        $this->assertNoEnvelope($this->createReceiver());
    }

    public function testUnacknowledgedMessageIsDeliveredAgainToTheNextConsumer(): void
    {
        $receiver = $this->createReceiver();

        $sendPasswordResetEmail = new SendPasswordResetEmail('user@example.com');

        $publishedMessageId = $this->publish($sendPasswordResetEmail);
        $this->receive($receiver);

        $receiver->close(); // closes the consumer without acknowledging the message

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
        $receiver->close();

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
        $receiver = $this->createReceiver(['retry_topic_mode' => 'same']);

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

    public function testSendToRetryWithDelayStampDelaysTheRetry(): void
    {
        $receiver = $this->createReceiver();

        $this->publish(new SendPasswordResetEmail('user@example.com'));
        $failedEnvelope = $this->receive($receiver);

        $sentToRetryAt = microtime(true);
        $receiver->sendToRetry($failedEnvelope->with(
            new RedeliveryStamp(1),
            new DelayStamp(self::DELAY_SECONDS * 1000),
        ));
        $receiver->ack($failedEnvelope);
        $this->receive($receiver);
        $elapsedSeconds = microtime(true) - $sentToRetryAt;

        self::assertDelayed($elapsedSeconds);
    }

    public function testSendToRetryKeepsTheMessageKey(): void
    {
        $receiver = $this->createReceiver();

        $this->publish(new SendPasswordResetEmail('user@example.com'));
        $failedEnvelope = $this->receive($receiver);
        $receiver->sendToRetry($failedEnvelope->with(new RedeliveryStamp(1), new MessageKeyStamp('user-1')));
        $receiver->ack($failedEnvelope);
        $retriedEnvelope = $this->receive($receiver);

        $retriedPulsarMessage = $retriedEnvelope->last(PulsarReceivedStamp::class)?->getMessage();

        self::assertNotNull($retriedPulsarMessage);

        // read from the Pulsar message: the serializer also restores the stamp from the headers, so the decoded
        // envelope would have it even if the key never reached the broker
        self::assertSame('user-1', $retriedPulsarMessage->getPartitionKey());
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

    public function testAllDoesNotReturnAckedMessages(): void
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

    public function testAllDoesNotReturnRejectedMessages(): void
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
            'connection' => $this->getConnectionConfig(),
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
            new ConsumerFactory($this->getDsn(), $options),
            new RetryProducerFactory($this->getDsn(), $options),
            new NullLogger(),
            Serializer::create(),
        );
    }

    /**
     * Publishes with the raw client, encoded by the same serializer `PulsarReceiver` decodes with.
     */
    private function publish(SendPasswordResetEmail $sendPasswordResetEmail): string
    {
        return $this->pulsarClient->publish(
            $this->pulsarProducer,
            new Envelope($sendPasswordResetEmail),
            Serializer::create(),
        );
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
