<?php

namespace AlmtLabs\MessengerPulsarBundle\Transport\Connection;

use Pulsar\Exception\RuntimeException;
use Pulsar\MessageOptions;
use Pulsar\Util\Helper;

/**
 * Builds the options of an outgoing Pulsar message and checks the message ID the broker returns.
 */
final class MessageHelper
{
    /**
     * @param array<string, string> $properties
     *
     * @return array<string, array<string, string>|int|string>
     */
    public static function createOptions(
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
     * @throws RuntimeException
     */
    public static function verifyId(string $id): void
    {
        $messsageIdData = Helper::unserializeID($id);

        // Pulsar returned an invalid message ID. One known cause is deduplication being
        // enabled while the message's sequence ID is lower than one already published.
        // Other conditions may also cause Pulsar to return a negative message ID.
        if ($messsageIdData->getLedgerId() < 0 || $messsageIdData->getEntryId() < 0) {
            throw new RuntimeException(sprintf('Invalid message ID returned from Pulsar producer: %s', $id));
        }
    }
}
