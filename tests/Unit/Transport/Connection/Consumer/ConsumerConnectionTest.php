<?php

namespace App\Tests\Unit\Transport\Connection\Consumer;

use AlmtLabs\MessengerPulsarBundle\Transport\Connection\Consumer\Consumer;
use AlmtLabs\MessengerPulsarBundle\Transport\Connection\Consumer\ConsumerConnection;
use PHPUnit\Framework\Attributes\CoversClass;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\MockObject\MockObject;
use PHPUnit\Framework\TestCase;
use Psr\Log\NullLogger;
use Pulsar\Exception\IOException;
use Pulsar\Exception\MessageNotFound;
use Pulsar\Exception\OptionsException;
use Pulsar\Exception\RuntimeException;

/**
 * Only what the broker can't produce on demand, or pure logic. Receiving, acknowledging, listing and retrying are
 * tested against the broker in `Integration/Transport/PulsarReceiverTest`.
 */
#[CoversClass(ConsumerConnection::class)]
final class ConsumerConnectionTest extends TestCase
{
    private Consumer&MockObject $consumer;

    private ConsumerConnection $connection;

    protected function setUp(): void
    {
        $this->consumer = $this->createMock(Consumer::class);

        $this->connection = new ConsumerConnection(new NullLogger(), $this->consumer);
    }

    public function testSendToRetryWrapsTheConsumerException(): void
    {
        $previous = new IOException('Broken pipe');

        $this->consumer->method('sendToRetry')->willThrowException($previous);

        try {
            $this->connection->sendToRetry('persistent://public/default/a-sub-retry', 'payload');
            self::fail('A RuntimeException was expected.');
        } catch (RuntimeException $ex) {
            self::assertSame('An error occurred while sending the message.', $ex->getMessage());
            self::assertSame($previous, $ex->getPrevious());
        }
    }

    /**
     * @return iterable<string, array{int}>
     */
    public static function invalidLimitProvider(): iterable
    {
        yield 'zero' => [0];
        yield 'negative' => [-1];
    }

    #[DataProvider('invalidLimitProvider')]
    public function testAllRejectsANonPositiveLimit(int $limit): void
    {
        $this->consumer->expects($this->never())->method('receive');

        $this->expectException(OptionsException::class);
        $this->expectExceptionMessage('Limit must be a positive integer.');

        $this->connection->all($limit);
    }

    /**
     * The client reports an empty queue as a `MessageNotFound` with the `Ignore` code. Any other code is a real error,
     * which must not be taken for an empty queue.
     */
    public function testAllRethrowsOtherMessageNotFoundErrors(): void
    {
        $previous = new MessageNotFound('command parse fail', MessageNotFound::CommandParseFail);

        $this->consumer->method('receive')->willThrowException($previous);

        $this->expectExceptionObject($previous);

        $this->connection->all();
    }
}
