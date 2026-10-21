<?php

namespace AlmtLabs\MessengerPulsarBundle\Transport\Connection;

use AlmtLabs\MessengerPulsarBundle\Transport\PulsarTransportFactory;
use Pulsar\Authentication\Jwt;
use Pulsar\Exception\OptionsException;
use Pulsar\Exception\RuntimeException;
use Pulsar\MessageOptions;
use Pulsar\Options;
use Pulsar\TLSOptions;
use Pulsar\Util\Helper;

/**
 * @phpstan-import-type PulsarConfig from PulsarTransportFactory
 */
abstract class AbstractConnection
{
    /**
     * Creates a connection based on the DSN and options.
     *
     * @param PulsarConfig $config
     */
    public function __construct(
        protected readonly string $dsn,
        protected readonly array $config = [],
    ) {
    }

    /**
     * @param array<string, string> $properties
     *
     * @return array<string, array<string, string>|int|string>
     */
    protected function createMessageOptions(
        array $properties = [],
        ?int $delaySeconds = null,
        ?int $sequenceId = null,
        ?string $key = null,
    ): array {
        $options = [
            MessageOptions::PROPERTIES => $properties,
        ];

        if (null !== $delaySeconds) {
            $options[MessageOptions::DELAY_SECONDS] = $delaySeconds;
        }

        if (null !== $sequenceId) {
            $options[MessageOptions::SEQUENCE_ID] = $sequenceId;
        }

        if (null !== $key) {
            $options[MessageOptions::KEY] = $key;
        }

        return $options;
    }

    /**
     * @throws OptionsException
     */
    protected function populateClientOptions(
        Options $clientOptions,
    ): Options {
        $connectionConfig = $this->config['connection'] ?? null;

        if (null === $connectionConfig) {
            return $clientOptions;
        }

        $clientOptions->setConnectTimeout($connectionConfig['connect_timeout'] ?? 10);

        if (null !== $jwtToken = $connectionConfig['jwt_token'] ?? null) {
            $clientOptions->setAuthentication(new Jwt($jwtToken));
        }

        if (null !== $proxyUrl = $connectionConfig['proxy_url'] ?? null) {
            $clientOptions->setProxyUrl($proxyUrl);
        }

        if (null !== $tlsOptions = $this->createTlsOptions()) {
            $clientOptions->setTLS($tlsOptions);
        }

        return $clientOptions;
    }

    /**
     * @throws RuntimeException
     */
    protected function verifyMessageId(string $id): void
    {
        $messsageIdData = Helper::unserializeID($id);

        // Pulsar returned an invalid message ID. One known cause is deduplication being
        // enabled while the message's sequence ID is lower than one already published.
        // Other conditions may also cause Pulsar to return a negative message ID.
        if ($messsageIdData->getLedgerId() < 0 || $messsageIdData->getEntryId() < 0) {
            throw new RuntimeException(sprintf('Invalid message ID returned from Pulsar producer: %s', $id));
        }
    }

    /**
     * @throws OptionsException
     */
    private function createTlsOptions(): ?TLSOptions
    {
        $connectionConfig = $this->config['connection'] ?? null;

        if (null === $connectionConfig) {
            return null;
        }

        $tlsConfig = $connectionConfig['tls'] ?? null;

        if (null === $tlsConfig) {
            return null;
        }

        $options = new TLSOptions('', '');
        $options->setUrl($this->dsn);

        if (!$options->isTLS()) {
            throw new OptionsException('TLS options provided but DSN does not indicate a secure connection.');
        }

        $cert = $tlsConfig['cert'] ?? '';
        if (!empty($cert) && !file_exists($cert)) {
            throw new OptionsException(sprintf('TLS certificate file "%s" does not exist.', $cert));
        }

        $key = $tlsConfig['key'] ?? '';
        if (!empty($key) && !file_exists($key)) {
            throw new OptionsException(sprintf('TLS key file "%s" does not exist.', $key));
        }

        $cacert = $tlsConfig['cacert'] ?? null;
        if (!empty($cacert) && !file_exists($cacert)) {
            throw new OptionsException(sprintf('TLS CA certificate file "%s" does not exist.', $cacert));
        }

        $verifyPeer = $tlsConfig['verify_peer'] ?? true;
        $verifyHost = $tlsConfig['verify_host'] ?? true;

        $tlsOptions = new TLSOptions($cert, $key);
        $tlsOptions->setUrl($this->dsn);
        if (!empty($cacert)) {
            $tlsOptions->setTrustCertsFilePath($cacert);
        }
        $tlsOptions->setAllowInsecureConnection(!$verifyPeer);
        $tlsOptions->setValidateHostname($verifyHost);

        return $tlsOptions;
    }
}
