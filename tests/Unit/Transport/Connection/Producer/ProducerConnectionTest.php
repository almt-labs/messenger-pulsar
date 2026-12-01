<?php

namespace App\Tests\Unit\Transport\Connection\Producer;

use AlmtLabs\MessengerPulsarBundle\Transport\Connection\Producer\ProducerConnection;
use PHPUnit\Framework\Attributes\CoversClass;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\MockObject\MockObject;
use PHPUnit\Framework\TestCase;
use Psr\Log\NullLogger;
use Pulsar\Exception\IOException;
use Pulsar\Exception\RuntimeException;
use Pulsar\Producer;

#[CoversClass(ProducerConnection::class)]
final class ProducerConnectionTest extends TestCase
{
    private Producer&MockObject $producer;

    private ProducerConnection $connection;

    protected function setUp(): void
    {
        $this->producer = $this->createMock(Producer::class);

        $this->connection = new ProducerConnection(new NullLogger(), $this->producer);
    }

    public function testDestructClosesTheProducer(): void
    {
        $this->producer->expects($this->once())->method('close');

        unset($this->connection);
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
