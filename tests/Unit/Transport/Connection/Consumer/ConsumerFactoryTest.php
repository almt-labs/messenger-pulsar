<?php

namespace App\Tests\Unit\Transport\Connection\Consumer;

use AlmtLabs\MessengerPulsarBundle\Transport\Connection\Consumer\ConsumerFactory;
use AlmtLabs\MessengerPulsarBundle\Transport\PulsarTransportFactory;
use PHPUnit\Framework\Attributes\CoversClass;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use Pulsar\Exception\OptionsException;

/**
 * @phpstan-import-type PulsarConfig from PulsarTransportFactory
 */
#[CoversClass(ConsumerFactory::class)]
final class ConsumerFactoryTest extends TestCase
{
    private const DSN = 'pulsar://localhost:6650';

    public function testCreateSubscribesToTheDerivedRetryTopics(): void
    {
        $options = $this->createFactory([
            'consumer' => [
                'topics' => ['persistent://public/default/a', 'persistent://public/default/b-retry'],
                'subscription' => ['name' => 'sub'],
            ],
        ])->createOptions();

        self::assertSame([
            'persistent://public/default/a',
            'persistent://public/default/b-retry',
            'persistent://public/default/a-sub-retry',
            'persistent://public/default/b-retry',
        ], $options->getTopics());
        self::assertSame('sub', $options->getSubscriptionName());
    }

    public function testCreateDoesNotAddRetryTopicsWhenRetryTopicIsSame(): void
    {
        $options = $this->createFactory([
            'consumer' => [
                'topic' => 'persistent://public/default/a',
                'retry_topic' => ConsumerFactory::RETRY_TOPIC_SAME,
                'subscription' => ['name' => 'sub'],
            ],
        ])->createOptions();

        self::assertSame(['persistent://public/default/a'], $options->getTopics());
    }

    /**
     * @return iterable<string, array{string, string}>
     */
    public static function retryTopicProvider(): iterable
    {
        yield 'plain topic' => [
            'persistent://public/default/a',
            'persistent://public/default/a-sub-retry',
        ];
        yield 'partitioned topic' => [
            'persistent://public/default/a-partition-3',
            'persistent://public/default/a-sub-retry',
        ];
        yield 'already a retry topic' => [
            'persistent://public/default/a-sub-retry',
            'persistent://public/default/a-sub-retry',
        ];
    }

    #[DataProvider('retryTopicProvider')]
    public function testGetRetryTopicDerivesTheTopicPerSubscription(string $topic, string $expected): void
    {
        $factory = $this->createFactory([
            'consumer' => ['topic' => 'persistent://public/default/a', 'subscription' => ['name' => 'sub']],
        ]);

        self::assertSame($expected, $factory->getRetryTopic($topic));
    }

    public function testGetRetryTopicReturnsTheSameTopicWhenRetryTopicIsSame(): void
    {
        $factory = $this->createFactory([
            'consumer' => [
                'retry_topic' => ConsumerFactory::RETRY_TOPIC_SAME,
                'subscription' => ['name' => 'sub'],
            ],
        ]);

        self::assertSame('persistent://public/default/a', $factory->getRetryTopic('persistent://public/default/a'));
    }

    /**
     * @return iterable<string, array{PulsarConfig, string}>
     */
    public static function invalidConfigProvider(): iterable
    {
        yield 'no consumer' => [
            ['topic' => 'persistent://public/default/a'],
            'No consumer configured for Pulsar transport.',
        ];
        yield 'root and consumer topic' => [
            [
                'topic' => 'persistent://public/default/a',
                'consumer' => ['topic' => 'persistent://public/default/a', 'subscription' => ['name' => 'sub']],
            ],
            'The root options cannot be set when consumer options are set.',
        ];
        yield 'no topic' => [
            ['consumer' => ['subscription' => ['name' => 'sub']]],
            "When consumer options aren't set, the root topic option is required.",
        ];
        yield 'no subscription' => [
            ['consumer' => ['topic' => 'persistent://public/default/a']],
            'Subscription options are required when consumer options are set.',
        ];
        yield 'no subscription name' => [
            ['consumer' => ['topic' => 'persistent://public/default/a', 'subscription' => ['type' => 'Shared']]],
            'Subscription name is required when subscription options are set.',
        ];
        yield 'invalid retry topic' => [
            [
                'consumer' => [
                    'topic' => 'persistent://public/default/a',
                    'retry_topic' => 'other',
                    'subscription' => ['name' => 'sub'],
                ],
            ],
            'Invalid retry_topic "other". Expected "same" or "derived".',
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
    private function createFactory(array $config): ConsumerFactory
    {
        return new ConsumerFactory(self::DSN, $config);
    }
}
