<?php

namespace AlmtLabs\MessengerPulsarBundle\Transport\Stamp;

use Symfony\Component\Messenger\Stamp\StampInterface;

/**
 * Defines the key of the message.
 *
 * The key is a string used by Pulsar for message routing, grouping, and compaction.
 *
 * When using topic compaction:
 * - Compaction works per key.
 * - Pulsar keeps the latest message associated with each key in the compacted topic.
 * - Messages without keys are not compacted.
 *
 * When using partitioned topics:
 * - Messages with the same key are routed to the same partition.
 *
 * When using `Key_Shared` subscriptions:
 * - Messages with the same key are delivered to the same consumer.
 *
 * Common use cases:
 * - Grouping messages by domain entity (e.g., userId, orderId, lawId)
 * - Keeping only the latest state per entity with topic compaction
 * - Ensuring ordered processing per entity
 *
 * Example:
 * If key = "order-123", all messages for this order will be routed to the same partition
 * and processed in order.
 */
final class MessageKeyStamp implements StampInterface
{
    public function __construct(private readonly string $key)
    {
    }

    public function getKey(): string
    {
        return $this->key;
    }
}
