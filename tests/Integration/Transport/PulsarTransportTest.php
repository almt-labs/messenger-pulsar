<?php

namespace App\Tests\Integration\Transport;

use AlmtLabs\MessengerPulsarBundle\Transport\PulsarTransport;
use AlmtLabs\MessengerPulsarBundle\Transport\PulsarTransportFactory;
use AlmtLabs\MessengerPulsarBundle\Transport\Stamp\MessageKeyStamp;
use AlmtLabs\MessengerPulsarBundle\Transport\Stamp\PulsarReceivedStamp;
use App\Message\SendPasswordResetEmail;
use PHPUnit\Framework\Attributes\CoversClass;
use PHPUnit\Framework\TestCase;
use Psr\Log\NullLogger;
use Symfony\Component\Messenger\Envelope;
use Symfony\Component\Messenger\Exception\TransportException;
use Symfony\Component\Messenger\Stamp\DelayStamp;
use Symfony\Component\Messenger\Stamp\RedeliveryStamp;
use Symfony\Component\Messenger\Stamp\TransportMessageIdStamp;
use Symfony\Component\Messenger\Transport\Serialization\Serializer;

/**
 * Runs the transport against the Pulsar broker of the Docker stack (`MESSENGER_TRANSPORT_DSN`).
 * Each test uses its own topic and subscription, so tests don't see each other's messages.
 *
 * @phpstan-import-type PulsarConfig from PulsarTransportFactory
 */
#[CoversClass(PulsarTransport::class)]
final class PulsarTransportTest extends TestCase
{
    private const SUBSCRIPTION = 'integration-test';

    // the consumer waits up to 3 seconds for each receive, so this allows a few attempts
    private const RECEIVE_TIMEOUT_SECONDS = 15;

    private string $topic;

    protected function setUp(): void
    {
        $this->topic = sprintf('persistent://almt-labs/test/integration-%s', bin2hex(random_bytes(8)));
    }

    public function testSentMessageIsReceivedWithItsStamps(): void
    {
        $transport = $this->createTransport();

        $sent = $transport->send(new Envelope(
            new SendPasswordResetEmail('user@example.com'),
            [new MessageKeyStamp('user-1')],
        ));
        $received = $this->receive($transport);

        $sentId = $sent->last(TransportMessageIdStamp::class)?->getId();
        self::assertNotNull($sentId);
        self::assertSame($sentId, $received->last(TransportMessageIdStamp::class)?->getId());
        self::assertEquals(new SendPasswordResetEmail('user@example.com'), $received->getMessage());

        $message = $received->last(PulsarReceivedStamp::class)?->getMessage();
        self::assertNotNull($message);
        self::assertSame($this->topic, $message->getTopic());
        self::assertSame('user-1', $message->getPartitionKey());

        $transport->ack($received);
    }

    public function testAckedMessageIsNotDeliveredAgain(): void
    {
        $transport = $this->createTransport();
        $transport->send(new Envelope(new SendPasswordResetEmail('user@example.com')));
        $transport->ack($this->receive($transport));
        unset($transport); // closes the consumer

        self::assertSame([], [...$this->createTransport()->get()]);
    }

    public function testRejectedMessageIsNotDeliveredAgain(): void
    {
        $transport = $this->createTransport();
        $transport->send(new Envelope(new SendPasswordResetEmail('user@example.com')));
        $transport->reject($this->receive($transport));
        unset($transport);

        self::assertSame([], [...$this->createTransport()->get()]);
    }

    public function testUnacknowledgedMessageIsDeliveredAgainToTheNextConsumer(): void
    {
        $transport = $this->createTransport();
        $sentId = $transport->send(new Envelope(new SendPasswordResetEmail('user@example.com')))
            ->last(TransportMessageIdStamp::class)?->getId();
        $this->receive($transport);
        unset($transport);

        $transport = $this->createTransport();
        $received = $this->receive($transport);

        self::assertSame($sentId, $received->last(TransportMessageIdStamp::class)?->getId());

        $transport->ack($received);
    }

    public function testSendToRetryWithDerivedRetryTopicDeliversTheMessageFromTheRetryTopic(): void
    {
        $transport = $this->createTransport();
        $transport->send(new Envelope(new SendPasswordResetEmail('user@example.com')));
        $failed = $this->receive($transport);
        $failedId = $failed->last(TransportMessageIdStamp::class)?->getId();

        $transport->sendToRetry($failed->with(new RedeliveryStamp(1)));
        $transport->ack($failed);
        $retried = $this->receive($transport);

        $message = $retried->last(PulsarReceivedStamp::class)?->getMessage();
        self::assertNotNull($message);
        self::assertSame(sprintf('%s-%s-retry', $this->topic, self::SUBSCRIPTION), $message->getTopic());
        self::assertSame($failedId, $message->getProperties()['original-message-id'] ?? null);
        self::assertSame(1, $retried->last(RedeliveryStamp::class)?->getRetryCount());
        self::assertEquals(new SendPasswordResetEmail('user@example.com'), $retried->getMessage());

        $transport->ack($retried);
    }

    public function testMessageFailingAgainStaysOnTheSameRetryTopicAndKeepsTheOriginalMessageId(): void
    {
        $transport = $this->createTransport();
        $transport->send(new Envelope(new SendPasswordResetEmail('user@example.com')));
        $failed = $this->receive($transport);
        $originalId = $failed->last(TransportMessageIdStamp::class)?->getId();

        $transport->sendToRetry($failed->with(new RedeliveryStamp(1)));
        $transport->ack($failed);
        $failedAgain = $this->receive($transport);

        $transport->sendToRetry($failedAgain->with(new RedeliveryStamp(2)));
        $transport->ack($failedAgain);
        $retried = $this->receive($transport);

        $message = $retried->last(PulsarReceivedStamp::class)?->getMessage();
        self::assertNotNull($message);
        self::assertSame(sprintf('%s-%s-retry', $this->topic, self::SUBSCRIPTION), $message->getTopic());
        self::assertSame($originalId, $message->getProperties()['original-message-id'] ?? null);
        self::assertSame(2, $retried->last(RedeliveryStamp::class)?->getRetryCount());

        $transport->ack($retried);
    }

    public function testSendToRetryWithSameRetryTopicDeliversTheMessageFromTheOriginalTopic(): void
    {
        $transport = $this->createTransport(['retry_topic' => 'same']);
        $transport->send(new Envelope(new SendPasswordResetEmail('user@example.com')));
        $failed = $this->receive($transport);

        $transport->sendToRetry($failed->with(new RedeliveryStamp(1)));
        $transport->ack($failed);
        $retried = $this->receive($transport);

        self::assertSame($this->topic, $retried->last(PulsarReceivedStamp::class)?->getMessage()->getTopic());

        $transport->ack($retried);
    }

    public function testDelayStampDelaysTheDelivery(): void
    {
        $delaySeconds = 5;
        $transport = $this->createTransport();

        $start = microtime(true);
        $transport->send(new Envelope(
            new SendPasswordResetEmail('user@example.com'),
            [new DelayStamp($delaySeconds * 1000)],
        ));
        $received = $this->receive($transport);

        self::assertGreaterThanOrEqual($delaySeconds - 1, microtime(true) - $start);

        $transport->ack($received);
    }

    public function testListingMethodsReturnTheWaitingMessages(): void
    {
        $transport = $this->createTransport();
        $sentIds = [];
        foreach (['first@example.com', 'second@example.com', 'third@example.com'] as $email) {
            $sentIds[] = $transport->send(new Envelope(new SendPasswordResetEmail($email)))
                ->last(TransportMessageIdStamp::class)?->getId();
        }

        self::assertSame(3, $transport->getMessageCount());

        $listedIds = array_map(
            static fn (Envelope $envelope): mixed => $envelope->last(TransportMessageIdStamp::class)?->getId(),
            [...$transport->all()],
        );
        self::assertSame($sentIds, $listedIds);
        self::assertCount(2, [...$transport->all(2)]);

        $found = $transport->find($sentIds[1]);
        self::assertNotNull($found);
        self::assertEquals(new SendPasswordResetEmail('second@example.com'), $found->getMessage());

        $transport->ack($found);

        self::assertSame(2, $transport->getMessageCount());
        self::assertNull($transport->find($sentIds[1]));
    }

    public function testSendThrowsATransportExceptionWhenTheBrokerIsUnreachable(): void
    {
        $transport = $this->createTransport(dsn: 'pulsar://pulsar:6651');

        $this->expectException(TransportException::class);

        $transport->send(new Envelope(new SendPasswordResetEmail('user@example.com')));
    }

    /**
     * @param array<string, mixed> $consumerConfig merged into the consumer section
     */
    private function createTransport(array $consumerConfig = [], ?string $dsn = null): PulsarTransport
    {
        /** @var PulsarConfig $options */
        $options = [
            'topic' => $this->topic,
            'connection' => [
                'jwt_token' => self::getEnv('MESSENGER_TOKEN'),
            ],
            'producer' => [
                // creates the subscription with the producer, so messages sent before the first receive are kept
                'initial_subscription_name' => self::SUBSCRIPTION,
            ],
            'consumer' => [
                'subscription' => [
                    'name' => self::SUBSCRIPTION,
                    'type' => 'Shared',
                    'initial_position' => 'Earliest',
                ],
                ...$consumerConfig,
            ],
        ];

        $transport = (new PulsarTransportFactory(new NullLogger()))->createTransport(
            $dsn ?? self::getEnv('MESSENGER_TRANSPORT_DSN'),
            $options,
            Serializer::create(),
        );

        self::assertInstanceOf(PulsarTransport::class, $transport);

        return $transport;
    }

    private function receive(PulsarTransport $transport): Envelope
    {
        $deadline = microtime(true) + self::RECEIVE_TIMEOUT_SECONDS;

        do {
            foreach ($transport->get() as $envelope) {
                return $envelope;
            }
        } while (microtime(true) < $deadline);

        self::fail(sprintf(
            'No message received from "%s" within %d seconds.',
            $this->topic,
            self::RECEIVE_TIMEOUT_SECONDS,
        ));
    }

    private static function getEnv(string $name): string
    {
        $value = $_SERVER[$name] ?? $_ENV[$name] ?? null;

        if (!is_string($value) || '' === $value) {
            self::markTestSkipped(sprintf('The "%s" env var is required by the integration tests.', $name));
        }

        return $value;
    }
}
