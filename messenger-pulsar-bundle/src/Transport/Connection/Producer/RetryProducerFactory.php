<?php

namespace AlmtLabs\MessengerPulsarBundle\Transport\Connection\Producer;

use AlmtLabs\MessengerPulsarBundle\Transport\PulsarTransportFactory;
use Pulsar\Exception\ConnectException;
use Pulsar\Exception\IOException;
use Pulsar\Exception\OptionsException;
use Pulsar\Exception\RuntimeException;
use Pulsar\Producer;
use Pulsar\ProducerOptions;

/**
 * Creates the producers that send failed messages to their retry topic, for `ConsumerConnection::sendToRetry()`.
 *
 * The settings come from `consumer.retry_producer` (`name`, `compression_type`, `initial_subscription_name`), not from
 * the `producer` section, which is only for sending. The section is optional: without it, the producers use the client
 * defaults. The shared `connection` config applies in both cases. The retry topic is given for each producer (it comes
 * from `consumer.retry_topic_mode`), so the section can't set a `topic`.
 *
 * Use `createForTopic()`/`createOptionsForTopic()`, not the inherited `create()`/`createOptions()`, which use the
 * configured topic. Not `final`, so tests can mock it.
 *
 * @phpstan-import-type PulsarRetryProducerConfig from PulsarTransportFactory
 */
class RetryProducerFactory extends ProducerFactory
{
    /**
     * @throws ConnectException
     * @throws IOException
     * @throws RuntimeException
     * @throws OptionsException
     */
    public function createForTopic(string $retryTopic): Producer
    {
        $producer = new Producer($this->dsn, $this->createOptionsForTopic($retryTopic));

        $producer->connect();

        return $producer;
    }

    /**
     * @throws OptionsException
     */
    public function createOptionsForTopic(string $retryTopic): ProducerOptions
    {
        return $this->buildOptions($retryTopic);
    }

    /**
     * Returns `consumer.retry_producer`, which takes the place of the `producer` section for the retry producers.
     *
     * @return PulsarRetryProducerConfig
     *
     * @throws OptionsException
     */
    protected function getProducerConfig(): array
    {
        $retryProducerConfig = $this->config['consumer']['retry_producer'] ?? [];

        // @phpstan-ignore function.impossibleType (YAML can set keys the documented shape doesn't list)
        if (array_key_exists('topic', $retryProducerConfig)) {
            throw new OptionsException(
                'The retry_producer options cannot set a topic.'
            );
        }

        return $retryProducerConfig;
    }
}
