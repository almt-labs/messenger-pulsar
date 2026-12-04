<?php

namespace AlmtLabs\MessengerPulsarBundle\Tests\Unit\Transport\Connection;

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

    /**
     * @return iterable<string, array{?int, ?int, ?string, array<string, array<string, string>|int|string>}>
     */
    public static function singleOptionProvider(): iterable
    {
        yield 'delay only' => [30, null, null, [
            MessageOptions::PROPERTIES => [],
            MessageOptions::DELAY_SECONDS => 30,
        ]];
        yield 'sequence id only' => [null, 5, null, [
            MessageOptions::PROPERTIES => [],
            MessageOptions::SEQUENCE_ID => 5,
        ]];
        yield 'key only' => [null, null, 'key-1', [
            MessageOptions::PROPERTIES => [],
            MessageOptions::KEY => 'key-1',
        ]];
        yield 'zero and empty values' => [0, 0, '', [
            MessageOptions::PROPERTIES => [],
            MessageOptions::DELAY_SECONDS => 0,
            MessageOptions::SEQUENCE_ID => 0,
            MessageOptions::KEY => '',
        ]];
    }

    /**
     * @param array<string, array<string, string>|int|string> $expected
     */
    #[DataProvider('singleOptionProvider')]
    public function testCreateOptionsOnlySkipsNullOptions(
        ?int $delaySeconds,
        ?int $sequenceId,
        ?string $key,
        array $expected,
    ): void {
        self::assertSame($expected, MessageHelper::createOptions([], $delaySeconds, $sequenceId, $key));
    }

    /**
     * @return iterable<string, array{string}>
     */
    public static function validMessageIdProvider(): iterable
    {
        yield 'positive ids' => ['1:2:0'];
        yield 'zero ids' => ['0:0:0'];
        yield 'partitioned' => ['1:2:3'];
    }

    #[DataProvider('validMessageIdProvider')]
    public function testVerifyIdAcceptsAValidMessageId(string $id): void
    {
        $this->expectNotToPerformAssertions();

        MessageHelper::verifyId($id);
    }

    public function testVerifyIdRejectsAMalformedMessageId(): void
    {
        $this->expectException(RuntimeException::class);

        MessageHelper::verifyId('1:2');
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
