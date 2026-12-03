<?php

namespace AlmtLabs\MessengerPulsarBundle\Transport\Connection\Producer;

use Psr\Log\LoggerInterface;
use Pulsar\Exception\ConnectException;
use Pulsar\Exception\IOException;
use Pulsar\Exception\OptionsException;

/**
 * Sends through a producer connection and reconnects when the connection is lost.
 *
 * Same strategy as the Symfony AMQP transport: on a connection error (socket closed by the broker, EOF, broker
 * restarting...) it drops the producer connection and sends again with a new one, up to `MAX_RECONNECTS` times.
 * The send callable creates the connection lazily, so a failed first connection is reconnected too.
 *
 * A send can fail after the broker has stored the message, so sending again may publish it twice. The broker drops
 * the copy only when the message has a sequence id (`MessageSequenceIdStamp`) and deduplication is enabled. Messages
 * sent to a retry topic never have one (`PulsarReceiver::sendToRetry()` removes it), so such a copy is handled twice
 * (at-least-once).
 */
final class ProducerReconnector
{
    public const MAX_RECONNECTS = 3;

    public function __construct(
        private readonly LoggerInterface $logger,
    ) {
    }

    /**
     * @template T
     *
     * @param callable(): T        $send           sends through the producer connection, creating it if needed
     * @param callable(): void     $dropConnection closes the producer connection, so the next send creates a new one
     * @param array<string, mixed> $logContext     added to the warning logged on each reconnect
     *
     * @return T
     *
     * @throws ConnectException
     * @throws IOException
     * @throws OptionsException
     */
    public function send(callable $send, callable $dropConnection, array $logContext): mixed
    {
        $reconnects = 0;

        while (true) {
            try {
                return $send();
            } catch (ConnectException|IOException $exception) {
                // IOException: the existing socket is stale (e.g. closed by the broker while idle).
                // ConnectException: opening the socket failed, including the reconnect done by the
                // next attempt, so a broker that is briefly unavailable is reconnected with backoff.
                if (++$reconnects > self::MAX_RECONNECTS) {
                    throw $exception;
                }

                $delayMs = $this->getReconnectDelayMs($reconnects);

                $this->logger->warning('Pulsar producer connection lost, reconnecting.', [
                    ...$logContext,
                    'attempt' => $reconnects,
                    'delay_ms' => $delayMs,
                    'exception' => $exception,
                ]);

                $dropConnection();

                if ($delayMs > 0) {
                    usleep($delayMs * 1000);
                }
            }
        }
    }

    /**
     * The first reconnect is immediate: the common case is the broker having closed an idle connection, and
     * reconnecting fixes it right away. The following ones use exponential backoff with jitter (~500ms, ~1s),
     * giving the broker time to release the old producer (fixed name) or finish restarting.
     */
    private function getReconnectDelayMs(int $reconnect): int
    {
        if ($reconnect <= 1) {
            return 0;
        }

        $baseMs = 500 * (2 ** ($reconnect - 2));

        return $baseMs + random_int(0, intdiv($baseMs, 5));
    }
}
