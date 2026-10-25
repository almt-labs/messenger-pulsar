<?php

namespace App\Tests\Unit\Transport;

use AlmtLabs\MessengerPulsarBundle\Transport\Connection\Consumer\Consumer;
use AlmtLabs\MessengerPulsarBundle\Transport\Connection\Consumer\ConsumerFactory;
use AlmtLabs\MessengerPulsarBundle\Transport\PulsarReceiver;
use AlmtLabs\MessengerPulsarBundle\Transport\PulsarTransportFactory;
use AlmtLabs\MessengerPulsarBundle\Transport\Stamp\PulsarReceivedStamp;
use PHPUnit\Framework\Attributes\CoversClass;
use PHPUnit\Framework\MockObject\MockObject;
use PHPUnit\Framework\TestCase;
use Psr\Log\LoggerInterface;
use Psr\Log\NullLogger;
use Pulsar\Exception\ConnectException;
use Pulsar\Exception\IOException;
use Pulsar\Exception\MessageNotFound;
use Pulsar\Exception\OptionsException;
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

    public function testGetTurnsAMissingConsumerConfigIntoATransportException(): void
    {
        $this->consumerFactory = $this->createConsumerFactory(['producer' => ['topic' => self::TOPIC]]);
        $this->consumerFactory->expects($this->never())->method('create');

        $this->expectException(TransportException::class);
        $this->expectExceptionMessage('No consumer configured for Pulsar transport.');

        $this->createReceiver()->get();
    }

    public function testAckAcknowledgesTheReceivedMessageAndLogsIt(): void
    {
        $message = $this->createMessage();

        $this->consumerFactory->method('create')->willReturn($this->consumer);
        $this->consumer->expects($this->once())->method('ack')->with($message);

        $logger = $this->createMock(LoggerInterface::class);
        $logger->expects($this->once())->method('info')->with('Message acknowledged.');

        $this->createReceiver(logger: $logger)->ack($this->createReceivedEnvelope($message));
    }

    public function testAckThrowsWhenTheEnvelopeHasNoPulsarReceivedStamp(): void
    {
        $this->consumerFactory->expects($this->never())->method('create');

        $this->expectException(TransportException::class);
        $this->expectExceptionMessage('No "PulsarReceivedStamp" stamp found on the Envelope.');

        $this->createReceiver()->ack(new Envelope(new \stdClass()));
    }

    public function testAckTurnsAnAckErrorIntoATransportExceptionAndLogsIt(): void
    {
        $previous = new IOException('Broken pipe');

        $this->consumerFactory->method('create')->willReturn($this->consumer);
        $this->consumer->method('ack')->willThrowException($previous);

        $logger = $this->createMock(LoggerInterface::class);
        $logger->expects($this->once())->method('error')->with('Failed to acknowledge message.');

        try {
            $this->createReceiver(logger: $logger)->ack($this->createReceivedEnvelope($this->createMessage()));
            self::fail('A TransportException was expected.');
        } catch (TransportException $ex) {
            self::assertSame($previous, $ex->getPrevious());
        }
    }

    public function testRejectAcknowledgesTheReceivedMessageAndLogsIt(): void
    {
        $message = $this->createMessage();

        $this->consumerFactory->method('create')->willReturn($this->consumer);
        $this->consumer->expects($this->once())->method('ack')->with($message);

        $logger = $this->createMock(LoggerInterface::class);
        $logger->expects($this->once())->method('info')->with('Message rejected.');

        $this->createReceiver(logger: $logger)->reject($this->createReceivedEnvelope($message));
    }

    public function testRejectThrowsWhenTheEnvelopeHasNoPulsarReceivedStamp(): void
    {
        $this->consumerFactory->expects($this->never())->method('create');

        $this->expectException(TransportException::class);
        $this->expectExceptionMessage('No "PulsarReceivedStamp" stamp found on the Envelope.');

        $this->createReceiver()->reject(new Envelope(new \stdClass()));
    }

    public function testRejectTurnsAnAckErrorIntoATransportExceptionAndLogsIt(): void
    {
        $previous = new IOException('Broken pipe');

        $this->consumerFactory->method('create')->willReturn($this->consumer);
        $this->consumer->method('ack')->willThrowException($previous);

        $logger = $this->createMock(LoggerInterface::class);
        $logger->expects($this->once())->method('error')->with('Failed to reject message.');

        try {
            $this->createReceiver(logger: $logger)->reject($this->createReceivedEnvelope($this->createMessage()));
            self::fail('A TransportException was expected.');
        } catch (TransportException $ex) {
            self::assertSame($previous, $ex->getPrevious());
        }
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

    public function testAllReturnsAnEnvelopePerMessage(): void
    {
        $first = $this->createMessage('1:1:0');
        $second = $this->createMessage('1:2:0');

        $this->consumerFactory->method('create')->willReturn($this->consumer);
        $this->consumer
            ->method('receive')
            ->willReturnOnConsecutiveCalls($first, $second, $this->throwException(new MessageNotFound()));

        $envelopes = [...$this->createReceiver()->all()];

        self::assertCount(2, $envelopes);
        self::assertSame($first, $envelopes[0]->last(PulsarReceivedStamp::class)?->getMessage());
        self::assertSame('1:1:0', $envelopes[0]->last(TransportMessageIdStamp::class)?->getId());
        self::assertSame($second, $envelopes[1]->last(PulsarReceivedStamp::class)?->getMessage());
        self::assertSame('1:2:0', $envelopes[1]->last(TransportMessageIdStamp::class)?->getId());
    }

    public function testAllPassesTheLimit(): void
    {
        $first = $this->createMessage('1:1:0');

        $this->consumerFactory->method('create')->willReturn($this->consumer);
        $this->consumer
            ->method('receive')
            ->willReturnOnConsecutiveCalls(
                $first,
                $this->createMessage('1:2:0'),
                $this->throwException(new MessageNotFound()),
            );

        $envelopes = [...$this->createReceiver()->all(1)];

        self::assertCount(1, $envelopes);
        self::assertSame($first, $envelopes[0]->last(PulsarReceivedStamp::class)?->getMessage());
    }

    public function testAllReturnsNoEnvelopeWhenNoMessageIsAvailable(): void
    {
        $this->consumerFactory->method('create')->willReturn($this->consumer);
        $this->consumer->method('receive')->willThrowException(new MessageNotFound());

        self::assertSame([], [...$this->createReceiver()->all()]);
    }

    public function testAllTurnsAConnectionErrorIntoATransportException(): void
    {
        $previous = new ConnectException('Connection refused');
        $this->consumerFactory->method('create')->willThrowException($previous);

        try {
            [...$this->createReceiver()->all()];
            self::fail('A TransportException was expected.');
        } catch (TransportException $ex) {
            self::assertSame($previous, $ex->getPrevious());
        }
    }

    public function testAllTurnsAnInvalidLimitIntoATransportException(): void
    {
        $this->consumerFactory->method('create')->willReturn($this->consumer);
        $this->consumer->method('receive')->willThrowException(new MessageNotFound());

        try {
            [...$this->createReceiver()->all(0)];
            self::fail('A TransportException was expected.');
        } catch (TransportException $ex) {
            self::assertSame('Limit must be a positive integer.', $ex->getMessage());
            self::assertInstanceOf(OptionsException::class, $ex->getPrevious());
        }
    }

    public function testFindReturnsTheEnvelopeOfTheGivenId(): void
    {
        $second = $this->createMessage('1:2:0');

        $this->consumerFactory->method('create')->willReturn($this->consumer);
        $this->consumer
            ->method('receive')
            ->willReturnOnConsecutiveCalls(
                $this->createMessage('1:1:0'),
                $second,
                $this->throwException(new MessageNotFound()),
            );

        $envelope = $this->createReceiver()->find('1:2:0');

        self::assertSame($second, $envelope?->last(PulsarReceivedStamp::class)?->getMessage());
        self::assertSame('1:2:0', $envelope->last(TransportMessageIdStamp::class)?->getId());
    }

    public function testFindReturnsNullWhenNoMessageHasTheGivenId(): void
    {
        $this->consumerFactory->method('create')->willReturn($this->consumer);
        $this->consumer
            ->method('receive')
            ->willReturnOnConsecutiveCalls(
                $this->createMessage('1:1:0'),
                $this->throwException(new MessageNotFound()),
            );

        self::assertNull($this->createReceiver()->find('9:9:0'));
    }

    public function testFindTurnsAConnectionErrorIntoATransportException(): void
    {
        $previous = new ConnectException('Connection refused');
        $this->consumerFactory->method('create')->willThrowException($previous);

        try {
            $this->createReceiver()->find('1:2:0');
            self::fail('A TransportException was expected.');
        } catch (TransportException $ex) {
            self::assertSame($previous, $ex->getPrevious());
        }
    }

    public function testGetMessageCountReturnsTheNumberOfMessages(): void
    {
        $this->consumerFactory->method('create')->willReturn($this->consumer);
        $this->consumer
            ->method('receive')
            ->willReturnOnConsecutiveCalls(
                $this->createMessage('1:1:0'),
                $this->createMessage('1:2:0'),
                $this->throwException(new MessageNotFound()),
            );

        self::assertSame(2, $this->createReceiver()->getMessageCount());
    }

    public function testGetMessageCountTurnsAConnectionErrorIntoATransportException(): void
    {
        $previous = new ConnectException('Connection refused');
        $this->consumerFactory->method('create')->willThrowException($previous);

        try {
            $this->createReceiver()->getMessageCount();
            self::fail('A TransportException was expected.');
        } catch (TransportException $ex) {
            self::assertSame($previous, $ex->getPrevious());
        }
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

    private function createMessage(string $id = '1:2:0'): Message
    {
        $message = $this->createStub(Message::class);
        $message->method('getMessageId')->willReturn($id);
        $message->method('getTopic')->willReturn(self::TOPIC);
        $message->method('getPayload')->willReturn('payload');
        $message->method('getProperties')->willReturn(['type' => \stdClass::class]);

        return $message;
    }

    private function createReceivedEnvelope(Message $message): Envelope
    {
        return new Envelope(new \stdClass(), [new PulsarReceivedStamp($message)]);
    }

    private function createReceiver(LoggerInterface $logger = new NullLogger()): PulsarReceiver
    {
        $serializer = $this->createStub(SerializerInterface::class);
        $serializer->method('encode')->willReturn(['body' => 'payload', 'headers' => ['type' => \stdClass::class]]);
        $serializer->method('decode')->willReturn(new Envelope(new \stdClass()));

        return new PulsarReceiver($this->consumerFactory, $logger, $serializer);
    }
}
