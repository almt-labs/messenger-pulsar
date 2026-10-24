<?php

namespace AlmtLabs\MessengerPulsarBundle\Transport\Connection\Consumer;

use AlmtLabs\MessengerPulsarBundle\Transport\Connection\ClientOptionsConfigurator;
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

        $subscriptionConfig = $consumerConfig['subscription'] ?? null;

        if (empty($subscriptionConfig)) {
            throw new OptionsException('Subscription options are required when consumer options are set.');
        }

        $subscriptionName = $this->getSubscriptionName();

        $consumerOptions->setTopics($this->getTopics($subscriptionName));

        $consumerOptions->setSubscription($subscriptionName);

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

        $consumerOptions->setReceiveQueueSize($this->getReceiveQueueSize());

        $reconnectPolicyConfig = $consumerConfig['reconnect_policy'] ?? [];

        $consumerOptions->setReconnectPolicy(
            $reconnectPolicyConfig['status'] ?? false,
            $reconnectPolicyConfig['interval'] ?? 3,
            $reconnectPolicyConfig['limit'] ?? 5
        );

        return $consumerOptions;
    }

    /**
     * @throws OptionsException
     */
    public function getName(): ?string
    {
        return $this->getConsumerConfig()['name'] ?? null;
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

        return $this->deriveRetryTopic($topic, $this->getSubscriptionName());
    }

    /**
     * Returns the topics the consumer subscribes to: the configured ones and, when the retry topic is derived,
     * their retry topics for the given subscription, each topic followed by its retry topic, without duplicates.
     *
     * @return list<string>
     *
     * @throws OptionsException
     */
    private function getTopics(string $subscriptionName): array
    {
        $rootTopic = $this->config['topic'] ?? null;
        $consumerConfig = $this->getConsumerConfig();
        $topic = $consumerConfig['topic'] ?? null;
        $topics = empty($topic) ? ($consumerConfig['topics'] ?? []) : [$topic];

        if (!empty($topics)) {
            if (!empty($rootTopic)) {
                throw new OptionsException('The root options cannot be set when consumer options are set.');
            }
        } elseif (empty($rootTopic)) {
            throw new OptionsException("When consumer options aren't set, the root topic option is required.");
        } else {
            $topics = [$rootTopic];
        }

        if (!$this->isRetryTopicDerived()) {
            return $topics;
        }

        $topicsWithRetry = [];

        foreach ($topics as $topic) {
            $topicsWithRetry[] = $topic;
            $topicsWithRetry[] = $this->deriveRetryTopic($topic, $subscriptionName);
        }

        // a configured retry topic derives to itself
        return array_values(array_unique($topicsWithRetry));
    }

    private function deriveRetryTopic(string $topic, string $subscriptionName): string
    {
        // remove partition topic flag
        $topic = (string) preg_replace('/-partition-\d+$/', '', $topic);
        $suffix = sprintf('-%s-retry', $subscriptionName);

        // already this subscription's retry topic: keep it, so a message failing again isn't sent to a new topic
        if (str_ends_with($topic, $suffix)) {
            return $topic;
        }

        return $topic.$suffix;
    }

    /**
     * Validated here because the client silently replaces a negative size with 1000 and accepts 0.
     *
     * @throws OptionsException
     */
    private function getReceiveQueueSize(): int
    {
        $receiveQueueSize = $this->getConsumerConfig()['receive_queue_size'] ?? 1000;

        if ($receiveQueueSize <= 0) {
            throw new OptionsException(sprintf(
                'Invalid receive_queue_size "%d". Expected a number greater than 0.',
                $receiveQueueSize,
            ));
        }

        return $receiveQueueSize;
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
