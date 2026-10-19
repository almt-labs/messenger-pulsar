<?php

namespace AlmtLabs\MessengerPulsarBundle\Transport\Override\PulsarClientPhp;

use Pulsar\Authentication\Authentication;
use Pulsar\Client;
use Pulsar\Compression\Compression;
use Pulsar\ConsumerOptions;
use Pulsar\Exception\ConnectException;
use Pulsar\Exception\IOException;
use Pulsar\Exception\MessageNotFound;
use Pulsar\Exception\OptionsException;
use Pulsar\Exception\RuntimeException;
use Pulsar\Message;
use Pulsar\Options;
use Pulsar\PartitionConsumer;
use Pulsar\Producer;
use Pulsar\ProducerOptions;
use Pulsar\Proto\CommandMessage;
use Pulsar\TLSOptions;
use Pulsar\Util\Packer;

/**
 * The original PulsarClientPhp Consumer class implements the message redelivery
 * strategy referred to in the Pulsar documentation as
 * [Negative Acknowledgment](https://pulsar.apache.org/docs/next/concepts-messaging/#negative-acknowledgment).
 *
 * This version implements the strategy referred to in the Pulsar documentation as
 * [Retry Letter Topic](https://pulsar.apache.org/docs/next/concepts-messaging/#retry-letter-topic).
 *
 * Changes from the original implementation:
 *   - The `nack` method was removed. Messages are no longer queued in
 *     `$nackMessageQueue` until `$nackRedeliveryDelay` has elapsed.
 *   - The `executeInternalNack` method was removed. Therefore, the client no longer sends
 *     `REDELIVER_UNACKNOWLEDGED_MESSAGES` commands for messages stored in `$nackMessageQueue`.
 *   - The `receive` method waits for incoming messages for up to three seconds instead of
 *     deriving the timeout from `$nackRedeliveryDelay`.
 *   - The `getWaitSeconds` method was removed because the wait timeout is no longer based
 *     on pending negative acknowledgements.
 */
class Consumer extends Client
{
    /**
     * @var \SplQueue<Message>
     */
    protected $messageQueue;

    /**
     * @var ConsumerOptions
     */
    protected $options;

    /**
     * @var array<PartitionConsumer>
     */
    protected $consumers = [];

    /**
     * @throws ConnectException
     * @throws IOException
     * @throws OptionsException
     * @throws RuntimeException
     */
    public function __construct(string $url, ConsumerOptions $options)
    {
        parent::__construct($url, $options);
    }

    /**
     * @throws ConnectException
     * @throws IOException
     * @throws OptionsException
     * @throws RuntimeException
     */
    public function connect(): void
    {
        $this->messageQueue = new \SplQueue();

        parent::initialization();

        /**
         * @var list<string> $topics
         */
        $topics = $this->topicManage->all();

        // Send Subscribe Command
        foreach ($topics as $id => $topic) {
            $this->consumers[$id] = new PartitionConsumer(
                $id,
                $topic,
                $this->topicManage->getConnection($topic),
                $this->options
            );
        }
    }

    /**
     * @throws IOException
     * @throws RuntimeException
     * @throws MessageNotFound
     */
    public function receive(bool $loop = true): Message
    {
        if (!$this->isHandshake) {
            throw new RuntimeException('not connect to pulsar server');
        }

        // send FLOW command
        $this->flow();

        // get message from local queue
        if (!$this->messageQueue->isEmpty()) {
            return $this->messageQueue->dequeue();
        }

        try {
            $response = $this->eventloop->wait(3);
        } catch (IOException $e) {
            $response = null;

            /**
             * @var array{status: bool, interval: int, limit: int} $policy
             */
            $policy = $this->options->getReconnectPolicy();
            // not enable reconnect
            if (!$policy['status']) {
                throw $e;
            }

            if ($this->reconnect($policy)) {
                return $this->receive($loop);
            }
        }

        // ping
        $this->ping();

        if (is_null($response)) {
            if (!$loop) {
                throw new MessageNotFound();
            }

            return $this->receive($loop);
        }

        $commandMessage = $response->getSubCommand();
        // It may appear that the current message is not CommandMessage
        if (!$commandMessage instanceof CommandMessage) {
            if (!$loop) {
                throw new MessageNotFound('command parse fail', MessageNotFound::CommandParseFail);
            }

            return $this->receive($loop);
        }

        $consumer = $this->getPartitionConsumer($commandMessage->getConsumerId());

        /**
         * @var array<Message> $messages
         */
        $messages = Packer::decode($commandMessage, $response->getBuffer(), $consumer->getTopic());

        foreach ($messages as $message) {
            // Save Options to Message Object
            $message->setOptions($this->options);

            $this->messageQueue->enqueue($message);
        }

        $consumer->decrement(sizeof($messages));

        return $this->messageQueue->dequeue();
    }

    /**
     * @return array<Message>
     *
     * @throws IOException
     * @throws MessageNotFound
     * @throws RuntimeException
     */
    public function batchReceive(bool $loop = true): array
    {
        $messages = [$this->receive($loop)];
        while (!$this->messageQueue->isEmpty()) {
            $messages[] = $this->messageQueue->dequeue();
        }

        return $messages;
    }

    /**
     * @throws \Exception
     */
    public function ack(Message $message): void
    {
        if (!$message->canAck()) {
            return;
        }

        // send CommandAck
        $this->getPartitionConsumer($message->getConsumerID())->ack($message);
    }

    /**
     * @throws IOException
     */
    public function close()
    {
        // Send Close Command
        foreach ($this->consumers as $consumer) {
            $consumer->close();
        }

        // Close tcp connection
        parent::close();
    }

    /**
     * @param array<string, array<string, string>|int|string> $options
     *
     * @throws ConnectException
     * @throws IOException
     * @throws OptionsException
     * @throws RuntimeException
     * @throws \Exception
     */
    public function sendToRetry(string $topic, string $payload, array $options = []): string
    {
        $producerOptions = new ProducerOptions();
        $producerOptions->setConnectTimeout(3);
        $producerOptions->setTopic($topic);
        $producerOptions->setInitialSubscriptionName($this->options->getSubscriptionName());
        $producerOptions->setCompression(Compression::ZLIB);

        /**
         * @var Authentication|null $authentication
         */
        $authentication = $this->options->offsetGet(Options::Authentication);
        if ($authentication) {
            $producerOptions->setAuthentication($authentication);
        }

        /**
         * @var TLSOptions|null $tls
         */
        $tls = $this->options->offsetGet('tls');
        if ($tls) {
            $producerOptions->setTLS($tls);
        }

        /**
         * @var string|null $proxyUrl
         */
        $proxyUrl = $this->options->offsetGet(Options::PROXY_URL);
        if ($proxyUrl) {
            $producerOptions->setProxyUrl($proxyUrl);
        }

        /**
         * @var string $url
         */
        $url = $this->options->getUrl()['url'];

        $producer = new Producer($url, $producerOptions);
        $producer->connect();
        $id = $producer->send($payload, $options);
        $producer->close();

        return $id;
    }

    /**
     * @throws OptionsException
     */
    public function getSubscriptionName(): string
    {
        return $this->options->getSubscriptionName();
    }

    /**
     * @param array{status: bool, interval: int, limit: int} $policy
     *
     * @throws IOException
     */
    protected function reconnect(array $policy): bool
    {
        ++$this->reconnect;
        echo sprintf(
            "consumer reconnect[%d] %s %s\n",
            $this->reconnect,
            $this->url,
            date('Y-m-d H:i:s')
        );

        try {
            // clear status
            $this->connections = [];
            $this->consumers = [];

            // connect
            $this->fetchPartitionTopicMetadata();
            $this->connect();
        } catch (\Throwable $e) {
            if ($policy['limit'] >= 1 && $this->reconnect >= $policy['limit']) {
                throw new IOException('Reconnection Fail');
            }

            // Preventing memory overflows
            $interval = $policy['interval'] > 0 ? $policy['interval'] : 5;
            sleep($interval);

            return $this->reconnect($policy);
        }

        echo sprintf("reconnect %s success %s\n", $this->url, date('Y-m-d H:i:s'));
        $this->reconnect = 0;

        return true;
    }

    /**
     * @throws \Exception
     */
    protected function flow(): void
    {
        foreach ($this->consumers as $consumer) {
            $consumer->flow();
        }
    }

    protected function getPartitionConsumer(int $consumerID): PartitionConsumer
    {
        return $this->consumers[$consumerID];
    }
}
