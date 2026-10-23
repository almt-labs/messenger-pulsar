<?php

namespace AlmtLabs\MessengerPulsarBundle\Transport\Connection\Consumer;

use AlmtLabs\MessengerPulsarBundle\Transport\Connection\ClientOptionsConfigurator;
use AlmtLabs\MessengerPulsarBundle\Transport\Override\PulsarClientPhp\Consumer;
use AlmtLabs\MessengerPulsarBundle\Transport\PulsarTransportFactory;
use Pulsar\ConsumerOptions;
use Pulsar\Exception\ConnectException;
use Pulsar\Exception\IOException;
use Pulsar\Exception\OptionsException;
use Pulsar\Exception\RuntimeException;
use Pulsar\Proto\CommandSubscribe\InitialPosition;
use Pulsar\SubscriptionType;

/**
 * Turns the transport config into the options of the Pulsar consumer, including the retry topic rules, then creates
 * the consumer and connects it to the broker. Not `final`, so tests can mock it.
 *
 * @phpstan-import-type PulsarConfig from PulsarTransportFactory
 * @phpstan-import-type PulsarConsumerConfig from PulsarTransportFactory
 */
class ConsumerFactory
{
    public const RETRY_TOPIC_SAME = 'same';
    public const RETRY_TOPIC_DERIVED = 'derived';

    /**
     * @param PulsarConfig $config
     */
    public function __construct(
        #[\SensitiveParameter]
        private readonly string $dsn,
        private readonly array $config = [],
    ) {
    }

    /**
     * @throws ConnectException
     * @throws IOException
     * @throws RuntimeException
     * @throws OptionsException
     */
    public function create(): Consumer
    {
        $consumer = new Consumer($this->dsn, $this->createOptions());

        $consumer->connect();

        return $consumer;
    }

    /**
     * @throws OptionsException
     */
    public function createOptions(): ConsumerOptions
    {
        $consumerConfig = $this->getConsumerConfig();

        $consumerOptions = ClientOptionsConfigurator::configure(new ConsumerOptions(), $this->dsn, $this->config);

        if (null !== $name = $this->getName()) {
            $consumerOptions->setConsumerName($name);
        }

        $rootTopic = $this->config['topic'] ?? null;
        $topic = $consumerConfig['topic'] ?? null;
        $topics = empty($topic) ? ($consumerConfig['topics'] ?? []) : [$topic];

        if (!empty($topics)) {
            if (!empty($rootTopic)) {
                throw new OptionsException('The root options cannot be set when consumer options are set.');
            }

            $consumerOptions->setTopics($topics);
        } elseif (empty($rootTopic)) {
            throw new OptionsException("When consumer options aren't set, the root topic option is required.");
        } else {
            $consumerOptions->setTopic($rootTopic);
        }

        $subscriptionConfig = $consumerConfig['subscription'] ?? null;

        if (empty($subscriptionConfig)) {
            throw new OptionsException('Subscription options are required when consumer options are set.');
        }

        $consumerOptions->setSubscription($this->getSubscriptionName());

        $consumerOptions->setSubscriptionType(match ($subscriptionConfig['type'] ?? null) {
            'Exclusive' => SubscriptionType::Exclusive,
            'Failover' => SubscriptionType::Failover,
            'Key_Shared' => SubscriptionType::Key_Shared,
            default => SubscriptionType::Shared,
        });

        $consumerOptions->setSubscriptionInitialPosition(match ($subscriptionConfig['initial_position'] ?? null) {
            'Earliest' => InitialPosition::Earliest(),
            default => InitialPosition::Latest(),
        });

        if ($this->isRetryTopicDerived()) {
            /**
             * @var list<string> $topics
             */
            $topics = $consumerOptions->getTopics();

            $retryTopics = array_map($this->getRetryTopic(...), $topics);

            $consumerOptions->setTopics(array_merge($topics, $retryTopics));
        }

        $consumerOptions->setReceiveQueueSize($consumerConfig['receive_queue_size'] ?? 1000);

        $reconnectPolicyConfig = $consumerConfig['reconnect_policy'] ?? [];

        $consumerOptions->setReconnectPolicy(
            $reconnectPolicyConfig['status'] ?? false,
            $reconnectPolicyConfig['interval'] ?? 3,
            $reconnectPolicyConfig['limit'] ?? 5
        );

        return $consumerOptions;
    }

    /**
     * Returns the topic a failed message from the given topic is sent to for retry.
     *
     * @throws OptionsException
     */
    public function getRetryTopic(string $topic): string
    {
        if (!$this->isRetryTopicDerived()) {
            return $topic;
        }

        if (preg_match('/-retry$/', $topic)) {
            return $topic;
        }

        return sprintf(
            '%s-%s-retry',
            // remove partition topic flag
            preg_replace('/-partition-\d+/', '', $topic),
            $this->getSubscriptionName()
        );
    }

    /**
     * @throws OptionsException
     */
    public function getName(): ?string
    {
        return $this->getConsumerConfig()['name'] ?? null;
    }

    /**
     * @throws OptionsException
     */
    private function getSubscriptionName(): string
    {
        $subscriptionName = $this->getConsumerConfig()['subscription']['name'] ?? null;

        if (empty($subscriptionName)) {
            throw new OptionsException('Subscription name is required when subscription options are set.');
        }

        return $subscriptionName;
    }

    /**
     * @throws OptionsException
     */
    private function isRetryTopicDerived(): bool
    {
        $consumerConfig = $this->getConsumerConfig();
        $retryTopic = $consumerConfig['retry_topic'] ?? self::RETRY_TOPIC_DERIVED;

        if (!in_array($retryTopic, [self::RETRY_TOPIC_SAME, self::RETRY_TOPIC_DERIVED], true)) {
            throw new OptionsException(sprintf(
                'Invalid retry_topic "%s". Expected "%s" or "%s".',
                $retryTopic,
                self::RETRY_TOPIC_SAME,
                self::RETRY_TOPIC_DERIVED,
            ));
        }

        return self::RETRY_TOPIC_DERIVED === $retryTopic;
    }

    /**
     * Read here and not in the constructor: `PulsarTransportFactory` builds this factory for every transport,
     * so a producer-only transport must not fail before a `PulsarReceiver` method is called.
     *
     * @return PulsarConsumerConfig
     *
     * @throws OptionsException
     */
    private function getConsumerConfig(): array
    {
        return $this->config['consumer']
            ?? throw new OptionsException('No consumer configured for Pulsar transport.');
    }
}
