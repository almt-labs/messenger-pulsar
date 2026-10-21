<?php

namespace AlmtLabs\MessengerPulsarBundle\Transport\Connection;

use AlmtLabs\MessengerPulsarBundle\Transport\Override\PulsarClientPhp\Consumer;
use AlmtLabs\MessengerPulsarBundle\Transport\PulsarTransportFactory;
use Psr\Log\LoggerInterface;
use Pulsar\ConsumerOptions;
use Pulsar\Exception\ConnectException;
use Pulsar\Exception\IOException;
use Pulsar\Exception\MessageNotFound;
use Pulsar\Exception\OptionsException;
use Pulsar\Exception\RuntimeException;
use Pulsar\Message;
use Pulsar\Proto\CommandSubscribe\InitialPosition;
use Pulsar\SubscriptionType;

/**
 * @phpstan-import-type PulsarConfig from PulsarTransportFactory
 * @phpstan-import-type PulsarConsumerConfig from PulsarTransportFactory
 */
final class ConsumerConnection extends AbstractConnection
{
    public const CONSUMER_RETRY_TOPIC_SAME = 'same';
    public const CONSUMER_RETRY_TOPIC_DERIVED = 'derived';

    private ?Consumer $consumer = null;

    /** @var Message[] */
    private array $messages = [];

    /**
     * Creates a connection based on the DSN and options.
     *
     * @param PulsarConfig $config
     */
    public function __construct(
        private readonly LoggerInterface $logger,
        string $dsn,
        array $config = [],
    ) {
        parent::__construct($dsn, $config);
    }

    public function __destruct()
    {
        if (null !== $this->consumer) {
            try {
                $this->consumer->close();

                $this->logger->debug('Consumer connection closed.', [
                    'dsn' => $this->dsn,
                    'consumer' => $this->getConsumerName(),
                ]);
            } catch (\Throwable) {
                // socket already closed by the broker; nothing to do
            } finally {
                $this->consumer = null;
            }
        }
    }

    /**
     * @throws ConnectException
     * @throws RuntimeException
     * @throws OptionsException
     * @throws IOException
     * @throws MessageNotFound
     */
    public function get(): ?Message
    {
        try {
            $loop = false; // Only try receive the first message, do not wait for messages if the queue is empty
            $message = $this->getConsumer()->receive($loop);
        } catch (MessageNotFound $exception) {
            if (MessageNotFound::Ignore === $exception->getCode()) {
                return null;
            }

            throw $exception;
        }

        return $message;
    }

    /**
     * @throws ConnectException
     * @throws RuntimeException
     * @throws OptionsException
     * @throws IOException
     */
    public function ack(Message $message): void
    {
        $this->getConsumer()->ack($message);

        $this->removeFromCache($message);
    }

    /**
     * @param array<string, string> $properties
     *
     * @throws ConnectException
     * @throws RuntimeException
     * @throws OptionsException
     * @throws IOException
     */
    public function sendToRetry(
        string $topic,
        string $payload,
        array $properties = [],
        ?int $delaySeconds = null,
        ?string $key = null,
    ): string {
        $options = $this->createMessageOptions($properties, $delaySeconds, null, $key);

        $retryTopic = (self::CONSUMER_RETRY_TOPIC_DERIVED === $this->getRetryTopicConfig())
            ? $this->createRetryTopic($topic, $this->getConsumer()->getSubscriptionName())
            : $topic;

        $consumer = $this->getConsumer();

        try {
            $id = $consumer->sendToRetry($retryTopic, $payload, $options);

            $this->verifyMessageId($id);

            return $id;
        } catch (\Exception $ex) {
            throw new RuntimeException('An error occurred while sending the message.', 0, $ex);
        }
    }

    /**
     * @return Message[]
     *
     * @throws ConnectException
     * @throws IOException
     * @throws OptionsException
     * @throws RuntimeException
     * @throws MessageNotFound
     */
    public function all(?int $limit = null): array
    {
        $allMessages = $this->findAll();

        if (null === $limit) {
            return $allMessages;
        }
        if ($limit <= 0) {
            throw new OptionsException('Limit must be a positive integer.');
        }

        return array_slice($allMessages, 0, $limit);
    }

    /**
     * @throws ConnectException
     * @throws IOException
     * @throws OptionsException
     * @throws RuntimeException
     * @throws MessageNotFound
     */
    public function find(mixed $id): ?Message
    {
        foreach ($this->findAll() as $message) {
            if ($message->getMessageId() === $id) {
                return $message;
            }
        }

        return null;
    }

    /**
     * @throws ConnectException
     * @throws IOException
     * @throws OptionsException
     * @throws RuntimeException
     * @throws MessageNotFound
     */
    public function getMessageCount(): int
    {
        return count($this->findAll());
    }

    /**
     * @return Message[]
     *
     * @throws ConnectException
     * @throws RuntimeException
     * @throws OptionsException
     * @throws IOException
     * @throws MessageNotFound
     */
    private function findAll(): array
    {
        // This method is used by several commands that operate on the failed queue.
        //
        // The only way to retrieve all messages is to repeatedly call receive()
        // until the queue becomes empty. However, once a message is received, it
        // remains pending acknowledgment (ack) or rejection, so subsequent calls
        // to receive() within the same process will not return those messages again.
        //
        // To ensure that subsequent calls to findAll() have access to the same
        // messages retrieved by the first call, the messages are cached in an
        // entity property and reused on subsequent calls.
        if (!empty($this->messages)) {
            return $this->messages;
        }

        while (true) {
            try {
                // Do not wait the message if there is no message available
                $loop = false;

                $message = $this->getConsumer()->receive($loop);

                $this->messages[] = $message;
            } catch (MessageNotFound $exception) {
                if (MessageNotFound::Ignore === $exception->getCode()) {
                    return $this->messages;
                }

                throw $exception;
            }
        }
    }

    private function removeFromCache(Message $message): void
    {
        foreach ($this->messages as $key => $cachedMessage) {
            if ($cachedMessage->getMessageId() === $message->getMessageId()) {
                unset($this->messages[$key]);

                break;
            }
        }
    }

    /**
     * @return PulsarConsumerConfig
     *
     * @throws OptionsException
     */
    private function getConsumerConfig(): array
    {
        return $this->config['consumer']
            ?? throw new OptionsException('No consumer configured for Pulsar transport.');
    }

    /**
     * @throws OptionsException
     */
    private function getConsumerName(): ?string
    {
        return $this->getConsumerConfig()['name'] ?? null;
    }

    /**
     * @throws ConnectException
     * @throws IOException
     * @throws RuntimeException
     * @throws OptionsException
     */
    private function createConsumer(): Consumer
    {
        $consumerConfig = $this->getConsumerConfig();

        /** @var ConsumerOptions $consumerOptions */
        $consumerOptions = $this->populateClientOptions(new ConsumerOptions());

        if (null !== $name = $this->getConsumerName()) {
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

        $subscriptionName = $subscriptionConfig['name'] ?? null;
        if (empty($subscriptionName)) {
            throw new OptionsException('Subscription name is required when subscription options are set.');
        }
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

        if (self::CONSUMER_RETRY_TOPIC_DERIVED === $this->getRetryTopicConfig()) {
            /**
             * @var list<string> $topics
             */
            $topics = $consumerOptions->getTopics();

            $retryTopics = array_map(
                fn (string $topic) => $this->createRetryTopic($topic, $subscriptionName),
                $topics
            );

            $consumerOptions->setTopics(array_merge($topics, $retryTopics));
        }

        $consumerOptions->setReceiveQueueSize($consumerConfig['receive_queue_size'] ?? 1000);

        $reconnectPolicyConfig = $consumerConfig['reconnect_policy'] ?? [];

        $consumerOptions->setReconnectPolicy(
            $reconnectPolicyConfig['status'] ?? false,
            $reconnectPolicyConfig['interval'] ?? 3,
            $reconnectPolicyConfig['limit'] ?? 5
        );

        return new Consumer($this->dsn, $consumerOptions);
    }

    /**
     * @throws OptionsException
     */
    private function getRetryTopicConfig(): string
    {
        $consumerConfig = $this->getConsumerConfig();
        $retryTopic = $consumerConfig['retry_topic'] ?? self::CONSUMER_RETRY_TOPIC_DERIVED;

        if (!in_array($retryTopic, [self::CONSUMER_RETRY_TOPIC_SAME, self::CONSUMER_RETRY_TOPIC_DERIVED], true)) {
            throw new OptionsException(sprintf('Invalid retry_topic "%s". Expected "%s" or "%s".', $retryTopic, self::CONSUMER_RETRY_TOPIC_SAME, self::CONSUMER_RETRY_TOPIC_DERIVED));
        }

        return $retryTopic;
    }

    private function createRetryTopic(string $topic, string $subscriptionName): string
    {
        if (preg_match('/-retry$/', $topic)) {
            return $topic;
        }

        return sprintf(
            '%s-%s-retry',
            // remove partition topic flag
            preg_replace('/-partition-\d+/', '', $topic),
            $subscriptionName
        );
    }

    /**
     * @throws ConnectException
     * @throws RuntimeException
     * @throws OptionsException
     * @throws IOException
     */
    private function getConsumer(): Consumer
    {
        if (null === $this->consumer) {
            $this->consumer = $this->createConsumer();

            $this->consumer->connect();

            $this->logger->debug('Consumer connection established.', [
                'dsn' => $this->dsn,
                'consumer' => $this->getConsumerName(),
            ]);
        }

        return $this->consumer;
    }
}
