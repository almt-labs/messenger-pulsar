<?php

namespace App\Tests\Integration\Transport;

use PHPUnit\Framework\TestCase;

/**
 * Runs against the Pulsar broker of the Docker stack (`MESSENGER_TRANSPORT_DSN`), in the `almt-labs/test` namespace
 * that `make pulsar-provision` creates with deduplication enabled.
 * Each test uses its own topic, so tests don't see each other's messages.
 *
 * The other side of each test doesn't go through the other half of the transport: the sender test reads with the
 * bundle's `Consumer` directly, and the receiver test publishes with the client library's own `Producer`.
 */
abstract class PulsarIntegrationTestCase extends TestCase
{
    protected const SUBSCRIPTION = 'integration-test';

    // the consumer waits up to 3 seconds for each receive, so this allows a few attempts
    protected const RECEIVE_TIMEOUT_SECONDS = 15;

    protected const DELAY_SECONDS = 5;

    protected string $topic;

    protected function setUp(): void
    {
        $this->topic = sprintf('persistent://almt-labs/test/integration-%s', bin2hex(random_bytes(8)));
    }

    /**
     * @return array{jwt_token: string}
     */
    protected static function getConnectionConfig(): array
    {
        return [
            'jwt_token' => self::getToken(),
        ];
    }

    protected static function getDsn(): string
    {
        return self::getEnv('MESSENGER_TRANSPORT_DSN');
    }

    protected static function getToken(): string
    {
        return self::getEnv('MESSENGER_TOKEN');
    }

    protected function failReceiveTimeout(): never
    {
        self::fail(sprintf(
            'No message received from "%s" within %d seconds.',
            $this->topic,
            self::RECEIVE_TIMEOUT_SECONDS,
        ));
    }

    protected static function assertDelayed(float $elapsedSeconds): void
    {
        // the client rounds the delivery time down to the second, so the delay can be up to 1 second shorter
        self::assertGreaterThanOrEqual(self::DELAY_SECONDS - 1, $elapsedSeconds);
        // the broker checks delayed messages every second and a receive waits up to 3 seconds
        self::assertLessThan(self::DELAY_SECONDS + 4, $elapsedSeconds);
    }

    private static function getEnv(string $name): string
    {
        $value = $_SERVER[$name] ?? $_ENV[$name] ?? null;

        if (!is_string($value) || '' === $value) {
            self::markTestSkipped(sprintf('The "%s" env var is required by the integration tests.', $name));
        }

        return $value;
    }
}
