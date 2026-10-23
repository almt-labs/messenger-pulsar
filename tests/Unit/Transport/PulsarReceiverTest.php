<?php

namespace App\Tests\Unit\Transport;

use AlmtLabs\MessengerPulsarBundle\Transport\Connection\Consumer\ConsumerFactory;
use AlmtLabs\MessengerPulsarBundle\Transport\Override\PulsarClientPhp\Consumer;
use AlmtLabs\MessengerPulsarBundle\Transport\PulsarReceiver;
use AlmtLabs\MessengerPulsarBundle\Transport\PulsarTransportFactory;
use AlmtLabs\MessengerPulsarBundle\Transport\Stamp\PulsarReceivedStamp;
use PHPUnit\Framework\Attributes\CoversClass;
use PHPUnit\Framework\MockObject\MockObject;
use PHPUnit\Framework\TestCase;
use Psr\Log\LoggerInterface;
use Psr\Log\NullLogger;
use Pulsar\Exception\ConnectException;
use Pulsar\Message;
use Symfony\Component\Messenger\Envelope;
use Symfony\Component\Messenger\Exception\TransportException;
use Symfony\Component\Messenger\Stamp\TransportMessageIdStamp;
use Symfony\Component\Messenger\Transport\Serialization\SerializerInterface;

/**
 * @phpstan-import-type PulsarConfig from PulsarTransportFactory
 */
#[CoversClass(PulsarReceiver::class)]
final class PulsarReceiverTest extends TestCase
{
    private const DSN = 'pulsar://localhost:6650';
    private const TOPIC = 'persistent://public/default/test';

    private Consumer&MockObject $consumer;

    private ConsumerFactory&MockObject $consumerFactory;

    protected function setUp(): void
    {
        $this->consumer = $this->createMock(Consumer::class);

        $this->consumerFactory = $this->createConsumerFactory([
            'consumer' => ['topic' => self::TOPIC, 'subscription' => ['name' => 'sub']],
        ]);
    }

    public function testGetCreatesTheConsumerOnlyOnce(): void
    {
        $this->consumerFactory->expects($this->once())->method('create')->willReturn($this->consumer);
        $this->consumer->method('receive')->willReturn($this->createMessage());

        $receiver = $this->createReceiver();
        $envelopes = [...$receiver->get()];
        $receiver->get();

        self::assertCount(1, $envelopes);
        self::assertSame('1:2:0', $envelopes[0]->last(TransportMessageIdStamp::class)?->getId());
    }

    public function testCreatingTheReceiverDoesNotCreateTheConsumer(): void
    {
        $this->consumerFactory->expects($this->never())->method('create');

        $this->createReceiver();
    }

    public function testGetTurnsAConnectionErrorIntoATransportExceptionAndLogsIt(): void
    {
        $previous = new ConnectException('Connection refused');
        $this->consumerFactory->method('create')->willThrowException($previous);

        $logger = $this->createMock(LoggerInterface::class);
        $logger->expects($this->once())->method('error')->with('Failed to receive message.');

        try {
            $this->createReceiver(logger: $logger)->get();
            self::fail('A TransportException was expected.');
        } catch (TransportException $ex) {
            self::assertSame($previous, $ex->getPrevious());
        }
    }

    public function testGetRetriesTheConnectionAfterAFailure(): void
    {
        $calls = 0;

        $this->consumerFactory
            ->expects($this->exactly(2))
            ->method('create')
            ->willReturnCallback(function () use (&$calls): Consumer {
                return 1 === ++$calls ? throw new ConnectException('Connection refused') : $this->consumer;
            });
        $this->consumer->method('receive')->willReturn($this->createMessage());

        $receiver = $this->createReceiver();

        try {
            $receiver->get();
            self::fail('A TransportException was expected.');
        } catch (TransportException) {
        }

        self::assertCount(1, [...$receiver->get()]);
    }

    public function testGetTurnsAMissingConsumerConfigIntoATransportException(): void
    {
        $this->consumerFactory = $this->createConsumerFactory(['producer' => ['topic' => self::TOPIC]]);
        $this->consumerFactory->expects($this->never())->method('create');

        $this->expectException(TransportException::class);
        $this->expectExceptionMessage('No consumer configured for Pulsar transport.');

        $this->createReceiver()->get();
    }

    public function testSendToRetryUsesTheRetryTopicOfTheFactory(): void
    {
        $this->consumerFactory->method('create')->willReturn($this->consumer);
        $this->consumer
            ->expects($this->once())
            ->method('sendToRetry')
            ->with(self::TOPIC.'-sub-retry', 'payload')
            ->willReturn('3:4:0');

        $envelope = new Envelope(new \stdClass(), [new PulsarReceivedStamp($this->createMessage())]);

        $envelope = $this->createReceiver()->sendToRetry($envelope);

        self::assertSame('3:4:0', $envelope->last(TransportMessageIdStamp::class)?->getId());
    }

    /**
     * Only `create()` is mocked, so `getName()` and `getRetryTopic()` read the given config.
     *
     * @param PulsarConfig $config
     */
    private function createConsumerFactory(array $config): ConsumerFactory&MockObject
    {
        return $this->getMockBuilder(ConsumerFactory::class)
            ->setConstructorArgs([self::DSN, $config])
            ->onlyMethods(['create'])
            ->getMock();
    }

    private function createMessage(): Message
    {
        $message = $this->createStub(Message::class);
        $message->method('getMessageId')->willReturn('1:2:0');
        $message->method('getTopic')->willReturn(self::TOPIC);
        $message->method('getPayload')->willReturn('payload');
        $message->method('getProperties')->willReturn(['type' => \stdClass::class]);

        return $message;
    }

    private function createReceiver(LoggerInterface $logger = new NullLogger()): PulsarReceiver
    {
        $serializer = $this->createStub(SerializerInterface::class);
        $serializer->method('encode')->willReturn(['body' => 'payload', 'headers' => ['type' => \stdClass::class]]);
        $serializer->method('decode')->willReturn(new Envelope(new \stdClass()));

        return new PulsarReceiver($this->consumerFactory, $logger, $serializer);
    }
}
