<?php

namespace App\Tests\Unit\Transport\Connection;

use AlmtLabs\MessengerPulsarBundle\Transport\Connection\MessageHelper;
use PHPUnit\Framework\Attributes\CoversClass;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use Pulsar\Exception\RuntimeException;
use Pulsar\MessageOptions;

#[CoversClass(MessageHelper::class)]
final class MessageHelperTest extends TestCase
{
    public function testCreateOptionsOnlySetsThePropertiesByDefault(): void
    {
        self::assertSame([MessageOptions::PROPERTIES => []], MessageHelper::createOptions());
    }

    public function testCreateOptionsSetsEveryGivenOption(): void
    {
        self::assertSame([
            MessageOptions::PROPERTIES => ['type' => 'App\Message\Foo'],
            MessageOptions::DELAY_SECONDS => 30,
            MessageOptions::SEQUENCE_ID => 5,
            MessageOptions::KEY => 'key-1',
        ], MessageHelper::createOptions(['type' => 'App\Message\Foo'], 30, 5, 'key-1'));
    }

    public function testVerifyIdAcceptsAValidMessageId(): void
    {
        $this->expectNotToPerformAssertions();

        MessageHelper::verifyId('1:2:0');
    }

    /**
     * @return iterable<string, array{string}>
     */
    public static function negativeMessageIdProvider(): iterable
    {
        yield 'negative ledger id' => ['-1:2:0'];
        yield 'negative entry id' => ['1:-1:0'];
    }

    #[DataProvider('negativeMessageIdProvider')]
    public function testVerifyIdRejectsANegativeMessageId(string $id): void
    {
        $this->expectException(RuntimeException::class);
        $this->expectExceptionMessage(sprintf('Invalid message ID returned from Pulsar producer: %s', $id));

        MessageHelper::verifyId($id);
    }
}
