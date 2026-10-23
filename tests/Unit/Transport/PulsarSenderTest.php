<?php

namespace App\Tests\Unit\Transport;

use AlmtLabs\MessengerPulsarBundle\Transport\Connection\Producer\ProducerFactory;
use AlmtLabs\MessengerPulsarBundle\Transport\PulsarSender;
use AlmtLabs\MessengerPulsarBundle\Transport\PulsarTransportFactory;
use PHPUnit\Framework\Attributes\CoversClass;
use PHPUnit\Framework\MockObject\MockObject;
use PHPUnit\Framework\TestCase;
use Psr\Log\LoggerInterface;
use Psr\Log\NullLogger;
use Pulsar\Exception\ConnectException;
use Pulsar\Producer;
use Symfony\Component\Messenger\Envelope;
use Symfony\Component\Messenger\Exception\TransportException;
use Symfony\Component\Messenger\Stamp\TransportMessageIdStamp;
use Symfony\Component\Messenger\Transport\Serialization\SerializerInterface;

/**
 * @phpstan-import-type PulsarConfig from PulsarTransportFactory
 */
#[CoversClass(PulsarSender::class)]
final class PulsarSenderTest extends TestCase
{
    private const DSN = 'pulsar://localhost:6650';
    private const TOPIC = 'persistent://public/default/test';

    private Producer&MockObject $producer;

    private ProducerFactory&MockObject $producerFactory;

    protected function setUp(): void
    {
        $this->producer = $this->createMock(Producer::class);

        $this->producerFactory = $this->createProducerFactory(['producer' => ['topic' => self::TOPIC]]);
    }

    public function testSendCreatesTheProducerOnlyOnce(): void
    {
        $this->producerFactory
            ->expects($this->once())
            ->method('create')
            ->willReturn($this->producer);
        $this->producer->method('send')->willReturn('1:2:0');

        $sender = $this->createSender();
        $envelope = $sender->send(new Envelope(new \stdClass()));
        $sender->send(new Envelope(new \stdClass()));

        self::assertSame('1:2:0', $envelope->last(TransportMessageIdStamp::class)?->getId());
    }

    public function testCreatingTheSenderDoesNotCreateTheProducer(): void
    {
        $this->producerFactory->expects($this->never())->method('create');

        $this->createSender();
    }

    public function testSendTurnsAConnectionErrorIntoATransportExceptionAndLogsIt(): void
    {
        $previous = new ConnectException('Connection refused');
        $this->producerFactory->method('create')->willThrowException($previous);

        $logger = $this->createMock(LoggerInterface::class);
        $logger->expects($this->once())->method('alert')->with('Failed to publish message.');

        try {
            $this->createSender(logger: $logger)->send(new Envelope(new \stdClass()));
            self::fail('A TransportException was expected.');
        } catch (TransportException $ex) {
            self::assertSame($previous, $ex->getPrevious());
        }
    }

    public function testSendRetriesTheConnectionAfterAFailure(): void
    {
        $calls = 0;

        $this->producerFactory
            ->expects($this->exactly(2))
            ->method('create')
            ->willReturnCallback(function () use (&$calls): Producer {
                return 1 === ++$calls ? throw new ConnectException('Connection refused') : $this->producer;
            });
        $this->producer->method('send')->willReturn('1:2:0');

        $sender = $this->createSender();

        try {
            $sender->send(new Envelope(new \stdClass()));
            self::fail('A TransportException was expected.');
        } catch (TransportException) {
        }

        $envelope = $sender->send(new Envelope(new \stdClass()));

        self::assertSame('1:2:0', $envelope->last(TransportMessageIdStamp::class)?->getId());
    }

    public function testSendTurnsAMissingProducerConfigIntoATransportException(): void
    {
        $this->expectException(TransportException::class);
        $this->expectExceptionMessage('No producer configured for Pulsar transport.');

        $this->producerFactory = $this->createProducerFactory(['topic' => self::TOPIC]);
        $this->producerFactory->expects($this->never())->method('create');

        $this->createSender()->send(new Envelope(new \stdClass()));
    }

    /**
     * Only `create()` is mocked, so `getTopic()` and `getName()` read the given config.
     *
     * @param PulsarConfig $config
     */
    private function createProducerFactory(array $config): ProducerFactory&MockObject
    {
        return $this->getMockBuilder(ProducerFactory::class)
            ->setConstructorArgs([self::DSN, $config])
            ->onlyMethods(['create'])
            ->getMock();
    }

    private function createSender(LoggerInterface $logger = new NullLogger()): PulsarSender
    {
        $serializer = $this->createStub(SerializerInterface::class);
        $serializer->method('encode')->willReturn(['body' => 'payload', 'headers' => ['type' => \stdClass::class]]);

        return new PulsarSender($this->producerFactory, $logger, $serializer);
    }
}
