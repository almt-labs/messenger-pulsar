<?php

namespace App\Tests\Unit\Transport\Connection\Producer;

use AlmtLabs\MessengerPulsarBundle\Transport\Connection\Producer\ProducerFactory;
use AlmtLabs\MessengerPulsarBundle\Transport\PulsarTransportFactory;
use PHPUnit\Framework\Attributes\CoversClass;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use Pulsar\Exception\OptionsException;
use Pulsar\Proto\CompressionType;

/**
 * @phpstan-import-type PulsarConfig from PulsarTransportFactory
 */
#[CoversClass(ProducerFactory::class)]
final class ProducerFactoryTest extends TestCase
{
    private const DSN = 'pulsar://localhost:6650';

    public function testCreateUsesTheProducerConfig(): void
    {
        $options = $this->createFactory([
            'producer' => [
                'name' => 'producer-1',
                'topic' => 'persistent://public/default/a',
                'initial_subscription_name' => 'sub',
            ],
        ])->createOptions();

        self::assertSame(['persistent://public/default/a'], $options->getTopics());
        self::assertSame('producer-1', $options->getProducerName());
        self::assertSame('sub', $options->getInitialSubscriptionName());
    }

    /**
     * @return iterable<string, array{?string, int}>
     */
    public static function compressionTypeProvider(): iterable
    {
        yield 'not set' => [null, CompressionType::NONE_VALUE];
        yield 'NONE' => ['NONE', CompressionType::NONE_VALUE];
        yield 'ZLIB' => ['ZLIB', CompressionType::ZLIB_VALUE];
        yield 'ZSTD' => ['ZSTD', CompressionType::ZSTD_VALUE];
    }

    #[DataProvider('compressionTypeProvider')]
    public function testGetCompressionTypeMapsTheConfig(?string $compressionType, int $expected): void
    {
        $producerConfig = ['topic' => 'persistent://public/default/a'];

        if (null !== $compressionType) {
            $producerConfig['compression_type'] = $compressionType;
        }

        self::assertSame($expected, $this->createFactory(['producer' => $producerConfig])->getCompressionType());
    }

    public function testGetTopicFallsBackToTheRootTopic(): void
    {
        $factory = $this->createFactory(['topic' => 'persistent://public/default/a', 'producer' => []]);

        self::assertSame('persistent://public/default/a', $factory->getTopic());
    }

    /**
     * @return iterable<string, array{PulsarConfig, string}>
     */
    public static function invalidConfigProvider(): iterable
    {
        yield 'no producer' => [
            ['topic' => 'persistent://public/default/a'],
            'No producer configured for Pulsar transport.',
        ];
        yield 'root and producer topic' => [
            ['topic' => 'persistent://public/default/a', 'producer' => ['topic' => 'persistent://public/default/a']],
            'The root options cannot be set when producer options are set.',
        ];
        yield 'no topic' => [
            ['producer' => []],
            "When producer options aren't set, the root topic option is required.",
        ];
        yield 'invalid compression type' => [
            ['producer' => ['topic' => 'persistent://public/default/a', 'compression_type' => 'LZ4']],
            'Invalid compression_type "LZ4". Expected "NONE", "ZLIB" or "ZSTD".',
        ];
    }

    /**
     * @param PulsarConfig $config
     */
    #[DataProvider('invalidConfigProvider')]
    public function testCreateRejectsAnInvalidConfig(array $config, string $message): void
    {
        $this->expectException(OptionsException::class);
        $this->expectExceptionMessage($message);

        $this->createFactory($config)->createOptions();
    }

    /**
     * @param PulsarConfig $config
     */
    private function createFactory(array $config): ProducerFactory
    {
        return new ProducerFactory(self::DSN, $config);
    }
}
