<?php

namespace Symfony\Component\DependencyInjection\Loader\Configurator;

use AlmtLabs\MessengerPulsarBundle\Command\ConfigReferenceCommand;
use AlmtLabs\MessengerPulsarBundle\Transport\PulsarTransportFactory;
use AlmtLabs\MessengerPulsarBundle\Transport\SymfonyMessenger\EventListener\SendFailedMessageForRetryListenerDecorator;
use Symfony\Component\DependencyInjection\ContainerInterface;

return static function (ContainerConfigurator $container): void {
    $container->services()
        // Lets Messenger create transports from pulsar:// and pulsar+ssl:// DSNs.
        ->set('almt_labs.messenger_pulsar.transport_factory', PulsarTransportFactory::class)
            ->call('setLogger', [service('logger')->ignoreOnInvalid()])
            ->tag('messenger.transport_factory')
            // Logs on Messenger's own channel, next to the worker's logs.
            ->tag('monolog.logger', ['channel' => 'messenger'])

        // Sends failed Pulsar messages to their retry topic. Symfony moves the tags of the decorated listener
        // (kernel.event_subscriber, monolog.logger) to this decorator. The decorator is removed when Messenger
        // is disabled, since the decorated listener doesn't exist then.
        ->set(
            'almt_labs.messenger_pulsar.send_failed_message_for_retry_listener',
            SendFailedMessageForRetryListenerDecorator::class,
        )
            ->decorate(
                'messenger.retry.send_failed_message_for_retry_listener',
                null,
                0,
                ContainerInterface::IGNORE_ON_INVALID_REFERENCE,
            )
            ->args([
                service('.inner'),
                service('messenger.retry_strategy_locator'),
                service('messenger.receiver_locator'),
                service('logger')->ignoreOnInvalid(),
                service('event_dispatcher'),
            ])

        // Prints the reference of the transport options (bin/console almt-labs:pulsar:config-reference).
        ->set('almt_labs.messenger_pulsar.config_reference_command', ConfigReferenceCommand::class)
            ->tag('console.command')
    ;
};
