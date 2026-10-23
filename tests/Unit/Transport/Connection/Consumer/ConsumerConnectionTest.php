<?php

namespace App\Tests\Unit\Transport\Connection\Consumer;

use AlmtLabs\MessengerPulsarBundle\Transport\Connection\Consumer\ConsumerConnection;
use AlmtLabs\MessengerPulsarBundle\Transport\Override\PulsarClientPhp\Consumer;
use PHPUnit\Framework\Attributes\CoversClass;
use PHPUnit\Framework\MockObject\MockObject;
use PHPUnit\Framework\TestCase;
use Psr\Log\NullLogger;
use Pulsar\Exception\IOException;
use Pulsar\Exception\MessageNotFound;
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

    public function testSendToRetrySendsToTheGivenTopic(): void
    {
        $this->consumer
            ->expects($this->once())
            ->method('sendToRetry')
            ->with('persistent://public/default/a-sub-retry', 'payload', [
                MessageOptions::PROPERTIES => ['type' => 'App\Message\Foo'],
                MessageOptions::DELAY_SECONDS => 30,
            ])
            ->willReturn('1:2:0');

        $id = $this->connection->sendToRetry(
            'persistent://public/default/a-sub-retry',
            'payload',
            ['type' => 'App\Message\Foo'],
            30,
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
}
