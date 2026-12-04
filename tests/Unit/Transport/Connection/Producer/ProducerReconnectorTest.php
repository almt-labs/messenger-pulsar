<?php

namespace AlmtLabs\MessengerPulsarBundle\Tests\Unit\Transport\Connection\Producer;

use AlmtLabs\MessengerPulsarBundle\Transport\Connection\Producer\ProducerReconnector;
use PHPUnit\Framework\Attributes\CoversClass;
use PHPUnit\Framework\TestCase;
use Psr\Log\LoggerInterface;
use Psr\Log\NullLogger;
use Pulsar\Exception\ConnectException;
use Pulsar\Exception\IOException;
use Pulsar\Exception\RuntimeException;

#[CoversClass(ProducerReconnector::class)]
final class ProducerReconnectorTest extends TestCase
{
    public function testSendReturnsTheResultOfTheSend(): void
    {
        $drops = 0;

        $result = $this->createReconnector()->send(
            static fn (): string => '1:2:0',
            static function () use (&$drops): void {
                ++$drops;
            },
            [],
        );

        self::assertSame('1:2:0', $result);
        self::assertSame(0, $drops);
    }

    public function testSendReconnectsAfterAnIOExceptionAndLogsAWarning(): void
    {
        $logger = $this->createMock(LoggerInterface::class);
        $logger
            ->expects($this->once())
            ->method('warning')
            ->with(
                'Pulsar producer connection lost, reconnecting.'
            );

        $calls = 0;
        $drops = 0;

        $result = $this->createReconnector($logger)->send(
            static function () use (&$calls): string {
                if (1 === ++$calls) {
                    throw new IOException('Broken pipe');
                }

                return '1:2:0';
            },
            static function () use (&$drops): void {
                ++$drops;
            },
            []
        );

        self::assertSame('1:2:0', $result);
        self::assertSame(2, $calls);
        self::assertSame(1, $drops);
    }

    public function testSendReconnectsAfterAConnectException(): void
    {
        $calls = 0;

        $result = $this->createReconnector()->send(
            static function () use (&$calls): string {
                if (1 === ++$calls) {
                    throw new ConnectException('Connection refused');
                }

                return '1:2:0';
            },
            static function (): void {
            },
            [],
        );

        self::assertSame('1:2:0', $result);
    }

    /**
     * Sleeps about 1.5 seconds: the second and third reconnects wait before sending again.
     */
    public function testSendGivesUpAfterThreeReconnects(): void
    {
        $previous = new IOException('Broken pipe');
        $calls = 0;
        $drops = 0;

        try {
            $this->createReconnector()->send(
                static function () use (&$calls, $previous): never {
                    ++$calls;

                    throw $previous;
                },
                static function () use (&$drops): void {
                    ++$drops;
                },
                [],
            );
        } catch (IOException $exception) {
            self::assertSame($previous, $exception);
        }

        self::assertSame(ProducerReconnector::MAX_RECONNECTS + 1, $calls);
        self::assertSame(ProducerReconnector::MAX_RECONNECTS, $drops);
    }

    public function testSendDoesNotReconnectAfterAnErrorThatIsNotALostConnection(): void
    {
        $previous = new RuntimeException('not connect to pulsar server');
        $calls = 0;
        $drops = 0;

        try {
            $this->createReconnector()->send(
                static function () use (&$calls, $previous): never {
                    ++$calls;

                    throw $previous;
                },
                static function () use (&$drops): void {
                    ++$drops;
                },
                [],
            );
        } catch (RuntimeException $exception) {
            self::assertSame($previous, $exception);
        }

        self::assertSame(1, $calls);
        self::assertSame(0, $drops);
    }

    private function createReconnector(LoggerInterface $logger = new NullLogger()): ProducerReconnector
    {
        return new ProducerReconnector($logger);
    }
}
