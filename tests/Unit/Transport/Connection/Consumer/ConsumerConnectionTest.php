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
use Pulsar\Message;
use Pulsar\MessageOptions;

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

    public function testDestructClosesTheConsumer(): void
    {
        $this->consumer->expects($this->once())->method('close');

        unset($this->connection);
    }

    public function testGetReturnsTheReceivedMessage(): void
    {
        $message = $this->createStub(Message::class);

        $this->consumer->expects($this->once())->method('receive')->with(false)->willReturn($message);

        self::assertSame($message, $this->connection->get());
    }

    public function testGetReturnsNullWhenNoMessageIsAvailable(): void
    {
        $this->consumer->method('receive')->willThrowException(new MessageNotFound());

        self::assertNull($this->connection->get());
    }

    public function testGetRethrowsOtherMessageNotFoundErrors(): void
    {
        $previous = new MessageNotFound('command parse fail', MessageNotFound::CommandParseFail);

        $this->consumer->method('receive')->willThrowException($previous);

        $this->expectExceptionObject($previous);

        $this->connection->get();
    }

    public function testAnAckedMessageIsNoLongerListed(): void
    {
        $first = $this->createMessage('1:1:0');
        $second = $this->createMessage('1:2:0');

        $this->consumer
            ->method('receive')
            ->willReturnOnConsecutiveCalls($first, $second, $this->throwException(new MessageNotFound()));

        self::assertSame(2, $this->connection->getMessageCount());

        $this->connection->ack($first);

        self::assertSame(1, $this->connection->getMessageCount());
        self::assertNull($this->connection->find('1:1:0'));
        self::assertSame($second, $this->connection->find('1:2:0'));
    }

    public function testSendToRetrySendsToTheGivenTopic(): void
    {
        $this->consumer
            ->expects($this->once())
            ->method('sendToRetry')
            ->with('persistent://public/default/a-sub-retry', 'payload', [
                MessageOptions::PROPERTIES => ['type' => 'App\Message\Foo'],
                MessageOptions::DELAY_SECONDS => 30,
                MessageOptions::KEY => 'key-1',
            ])
            ->willReturn('1:2:0');

        $id = $this->connection->sendToRetry(
            'persistent://public/default/a-sub-retry',
            'payload',
            ['type' => 'App\Message\Foo'],
            30,
            'key-1',
        );

        self::assertSame('1:2:0', $id);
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

    public function testAllReceivesTheMessagesOnlyOnce(): void
    {
        $first = $this->createStub(Message::class);
        $second = $this->createStub(Message::class);

        $this->consumer
            ->expects($this->exactly(3))
            ->method('receive')
            ->willReturnOnConsecutiveCalls($first, $second, $this->throwException(new MessageNotFound()));

        self::assertSame([$first, $second], $this->connection->all());
        self::assertSame([$first], $this->connection->all(1));
    }

    public function testAllReturnsAnEmptyListWhenNoMessageIsAvailable(): void
    {
        $this->consumer->method('receive')->willThrowException(new MessageNotFound());

        self::assertSame([], $this->connection->all());
    }

    public function testAllReturnsEveryMessageWhenTheLimitIsAboveTheMessageCount(): void
    {
        $message = $this->createStub(Message::class);

        $this->consumer
            ->method('receive')
            ->willReturnOnConsecutiveCalls($message, $this->throwException(new MessageNotFound()));

        self::assertSame([$message], $this->connection->all(5));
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
        $this->consumer->method('receive')->willThrowException(new MessageNotFound());

        $this->expectException(OptionsException::class);
        $this->expectExceptionMessage('Limit must be a positive integer.');

        $this->connection->all($limit);
    }

    public function testAllRethrowsOtherMessageNotFoundErrors(): void
    {
        $previous = new MessageNotFound('command parse fail', MessageNotFound::CommandParseFail);

        $this->consumer->method('receive')->willThrowException($previous);

        $this->expectExceptionObject($previous);

        $this->connection->all();
    }

    public function testFindReturnsTheMessageWithTheGivenId(): void
    {
        $first = $this->createMessage('1:1:0');
        $second = $this->createMessage('1:2:0');

        $this->consumer
            ->expects($this->exactly(3))
            ->method('receive')
            ->willReturnOnConsecutiveCalls($first, $second, $this->throwException(new MessageNotFound()));

        self::assertSame($second, $this->connection->find('1:2:0'));
        self::assertSame($first, $this->connection->find('1:1:0'));
    }

    public function testFindReturnsNullWhenNoMessageHasTheGivenId(): void
    {
        $this->consumer
            ->method('receive')
            ->willReturnOnConsecutiveCalls(
                $this->createMessage('1:1:0'),
                $this->throwException(new MessageNotFound()),
            );

        self::assertNull($this->connection->find('9:9:0'));
    }

    public function testGetMessageCountCountsTheMessagesOnlyOnce(): void
    {
        $this->consumer
            ->expects($this->exactly(3))
            ->method('receive')
            ->willReturnOnConsecutiveCalls(
                $this->createStub(Message::class),
                $this->createStub(Message::class),
                $this->throwException(new MessageNotFound()),
            );

        $firstCount = $this->connection->getMessageCount();
        $secondCount = $this->connection->getMessageCount();

        self::assertSame(2, $firstCount);
        self::assertSame(2, $secondCount);
    }

    public function testGetMessageCountReturnsZeroWhenNoMessageIsAvailable(): void
    {
        $this->consumer->method('receive')->willThrowException(new MessageNotFound());

        self::assertSame(0, $this->connection->getMessageCount());
    }

    private function createMessage(string $id): Message
    {
        return $this->createConfiguredStub(Message::class, ['getMessageId' => $id]);
    }
}
