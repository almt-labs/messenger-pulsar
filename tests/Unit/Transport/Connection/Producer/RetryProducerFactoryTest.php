<?php

namespace App\Tests\Unit\Transport\Connection\Producer;

use AlmtLabs\MessengerPulsarBundle\Transport\Connection\Producer\RetryProducerFactory;
use AlmtLabs\MessengerPulsarBundle\Transport\PulsarTransportFactory;
use PHPUnit\Framework\Attributes\CoversClass;
use PHPUnit\Framework\TestCase;
use Pulsar\Exception\OptionsException;
use Pulsar\Proto\CompressionType;

/**
 * @phpstan-import-type PulsarConfig from PulsarTransportFactory
 */
#[CoversClass(RetryProducerFactory::class)]
final class RetryProducerFactoryTest extends TestCase
{
    private const DSN = 'pulsar://localhost:6650';
    private const RETRY_TOPIC = 'persistent://public/default/a-sub-retry';

    public function testCreateOptionsForTopicUsesTheRetryProducerConfigWithTheRetryTopic(): void
    {
        $factory = $this->createFactory([
            'consumer' => [
                'retry_producer' => [
                    'name' => 'retry-producer',
                    'compression_type' => 'ZLIB',
                    'initial_subscription_name' => 'sub',
                ],
            ],
        ]);

        $options = $factory->createOptionsForTopic(self::RETRY_TOPIC);

        self::assertSame([self::RETRY_TOPIC], $options->getTopics());
        self::assertSame('retry-producer', $options->getProducerName());
        self::assertSame('sub', $options->getInitialSubscriptionName());
        self::assertSame(CompressionType::ZLIB_VALUE, $factory->getCompressionType());
    }

    public function testCreateOptionsForTopicIgnoresTheProducerSectionAndTheConfiguredTopics(): void
    {
        $factory = $this->createFactory([
            'producer' => [
                'name' => 'producer-1',
                'topic' => 'persistent://public/default/b',
                'compression_type' => 'ZSTD',
            ],
            'consumer' => ['topic' => 'persistent://public/default/a'],
        ]);

        $options = $factory->createOptionsForTopic(self::RETRY_TOPIC);

        self::assertSame([self::RETRY_TOPIC], $options->getTopics());
        self::assertNull($factory->getName());
        self::assertSame(CompressionType::NONE_VALUE, $factory->getCompressionType());
    }

    public function testCreateOptionsForTopicUsesTheClientDefaultsWithoutRetryProducerConfig(): void
    {
        $factory = $this->createFactory(['consumer' => []]);

        $options = $factory->createOptionsForTopic(self::RETRY_TOPIC);

        self::assertSame([self::RETRY_TOPIC], $options->getTopics());
        self::assertNull($factory->getName());
        self::assertSame(CompressionType::NONE_VALUE, $factory->getCompressionType());
    }

    public function testCreateOptionsForTopicRejectsATopicInTheRetryProducerConfig(): void
    {
        $config = ['consumer' => ['retry_producer' => ['topic' => 'persistent://public/default/c']]];

        $this->expectException(OptionsException::class);
        $this->expectExceptionMessage('The retry_producer options cannot set a topic.');

        // a topic isn't part of the documented shape, but YAML can still set one
        $this->createFactory($config)->createOptionsForTopic(self::RETRY_TOPIC);
    }

    public function testCreateOptionsForTopicRejectsAnInvalidRetryProducerConfig(): void
    {
        $this->expectException(OptionsException::class);
        $this->expectExceptionMessage('Invalid compression_type "LZ4". Expected "NONE", "ZLIB" or "ZSTD".');

        $this->createFactory(['consumer' => ['retry_producer' => ['compression_type' => 'LZ4']]])
            ->createOptionsForTopic(self::RETRY_TOPIC);
    }

    /**
     * @param PulsarConfig $config
     */
    private function createFactory(array $config): RetryProducerFactory
    {
        return new RetryProducerFactory(self::DSN, $config);
    }
}
