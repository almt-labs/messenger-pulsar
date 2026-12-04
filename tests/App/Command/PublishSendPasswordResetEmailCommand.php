<?php

namespace AlmtLabs\MessengerPulsarBundle\Tests\App\Command;

use AlmtLabs\MessengerPulsarBundle\Tests\App\Message\SendPasswordResetEmail;
use AlmtLabs\MessengerPulsarBundle\Transport\Stamp\MessageKeyStamp;
use Symfony\Component\Console\Attribute\AsCommand;
use Symfony\Component\Console\Command\Command;
use Symfony\Component\Console\Input\InputArgument;
use Symfony\Component\Console\Input\InputInterface;
use Symfony\Component\Console\Output\OutputInterface;
use Symfony\Component\Console\Style\SymfonyStyle;
use Symfony\Component\Messenger\MessageBusInterface;

#[AsCommand(
    name: 'app:publish-send-password-reset-email',
    description: 'Publish SendPasswordResetEmail message',
)]
class PublishSendPasswordResetEmailCommand extends Command
{
    public function __construct(private readonly MessageBusInterface $bus)
    {
        parent::__construct();
    }

    protected function configure(): void
    {
        $this->addArgument(
            'email',
            InputArgument::OPTIONAL,
            'Email address of the user who requested the password reset',
        );
    }

    protected function execute(InputInterface $input, OutputInterface $output): int
    {
        $io = new SymfonyStyle($input, $output);

        if (!is_string($email = $input->getArgument('email'))) {
            $email = 'messenger.pulsar@almt-labs.gov';
        }

        if (false === filter_var($email, FILTER_VALIDATE_EMAIL)) {
            $io->error(sprintf('"%s" is not a valid email address.', $email));

            return Command::INVALID;
        }

        $message = new SendPasswordResetEmail($email);

        // Key by email so every reset request of the same user goes to the same partition, in order.
        $this->bus->dispatch($message, [new MessageKeyStamp($email)]);

        $io->success(sprintf('SendPasswordResetEmail message published for "%s".', $email));

        return Command::SUCCESS;
    }
}
