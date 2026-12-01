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

    public function testCloseClosesTheProducer(): void
    {
        $this->producer->expects($this->once())->method('close');

        $this->connection->close();
    }

    /**
     * `PulsarSender` closes the connection after a connection error, when the broker may have closed the socket.
     */
    public function testCloseIgnoresTheErrorOfASocketAlreadyClosed(): void
    {
        $this->producer->method('close')->willThrowException(new IOException('socket is closed'));

        $this->connection->close();

        $this->expectNotToPerformAssertions();
    }

    /**
     * @return iterable<string, array{string, string}>
     */
    public static function invalidMessageIdProvider(): iterable
    {
        yield 'negative ledger id' => ['-1:2:0', 'Invalid message ID returned from Pulsar producer: -1:2:0'];
        yield 'negative entry id' => ['1:-1:0', 'Invalid message ID returned from Pulsar producer: 1:-1:0'];
        // rejected by the client's `Helper::unserializeID()` before the ledger and entry checks
        yield 'wrong format' => ['1:2', 'Wrong message ID format'];
    }

    #[DataProvider('invalidMessageIdProvider')]
    public function testSendThrowsWhenPulsarReturnsAnInvalidMessageId(string $id, string $message): void
    {
        $this->producer->method('send')->willReturn($id);

        $this->expectException(RuntimeException::class);
        $this->expectExceptionMessage($message);

        $this->connection->send('payload');
    }
}
