<?php

namespace App\Tests\Unit\Transport\Connection;

use AlmtLabs\MessengerPulsarBundle\Transport\Connection\ProducerConnection;
use PHPUnit\Framework\Attributes\CoversClass;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\MockObject\MockObject;
use PHPUnit\Framework\TestCase;
use Psr\Log\NullLogger;
use Pulsar\Exception\IOException;
use Pulsar\Exception\RuntimeException;
use Pulsar\MessageOptions;
use Pulsar\Producer;

#[CoversClass(ProducerConnection::class)]
final class ProducerConnectionTest extends TestCase
{
    private Producer&MockObject $producer;

    private ProducerConnection $connection;

    protected function setUp(): void
    {
        $this->producer = $this->createMock(Producer::class);

        $this->connection = new ProducerConnection(new NullLogger(), 'pulsar://localhost:6650', [
            'producer' => ['topic' => 'persistent://public/default/test'],
        ]);

        // Inject the mocked producer, so getProducer() does not connect to a broker.
        (new \ReflectionProperty(ProducerConnection::class, 'producer'))->setValue($this->connection, $this->producer);
    }

    public function testSendReturnsTheMessageId(): void
    {
        $this->producer
            ->expects($this->once())
            ->method('send')
            ->with('payload', [MessageOptions::PROPERTIES => []])
            ->willReturn('1:2:0');

        self::assertSame('1:2:0', $this->connection->send('payload'));
    }

    public function testSendPassesTheMessageOptions(): void
    {
        $this->producer
            ->expects($this->once())
            ->method('send')
            ->with('payload', [
                MessageOptions::PROPERTIES => ['type' => 'App\Message\Foo'],
                MessageOptions::DELAY_SECONDS => 30,
                MessageOptions::SEQUENCE_ID => 5,
                MessageOptions::KEY => 'key-1',
            ])
            ->willReturn('1:2:0');

        $id = $this->connection->send('payload', ['type' => 'App\Message\Foo'], 30, 5, 'key-1');

        self::assertSame('1:2:0', $id);
    }

    /**
     * @return iterable<string, array{string}>
     */
    public static function invalidMessageIdProvider(): iterable
    {
        yield 'negative ledger id' => ['-1:2:0'];
        yield 'negative entry id' => ['1:-1:0'];
        yield 'wrong format' => ['1:2'];
    }

    #[DataProvider('invalidMessageIdProvider')]
    public function testSendThrowsWhenPulsarReturnsAnInvalidMessageId(string $id): void
    {
        $this->producer->method('send')->willReturn($id);

        try {
            $this->connection->send('payload');
            self::fail('A RuntimeException was expected.');
        } catch (RuntimeException $ex) {
            self::assertSame('An error occurred while sending the message.', $ex->getMessage());
            self::assertInstanceOf(RuntimeException::class, $ex->getPrevious());
        }
    }

    public function testSendWrapsTheProducerException(): void
    {
        $previous = new IOException('Broken pipe');

        $this->producer->method('send')->willThrowException($previous);

        try {
            $this->connection->send('payload');
            self::fail('A RuntimeException was expected.');
        } catch (RuntimeException $ex) {
            self::assertSame('An error occurred while sending the message.', $ex->getMessage());
            self::assertSame($previous, $ex->getPrevious());
        }
    }
}
