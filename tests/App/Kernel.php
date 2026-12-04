<?php

namespace AlmtLabs\MessengerPulsarBundle\Tests\App;

use Symfony\Bundle\FrameworkBundle\Kernel\MicroKernelTrait;
use Symfony\Component\HttpKernel\Kernel as BaseKernel;

/**
 * The application the functional tests boot, and that bin/console runs to try the transport by hand.
 *
 * Its config is in tests/App/config. The project dir stays the repository root, so var/ and the .env files are there.
 */
class Kernel extends BaseKernel
{
    use MicroKernelTrait;

    public function getProjectDir(): string
    {
        return \dirname(__DIR__, 2);
    }

    private function getConfigDir(): string
    {
        return __DIR__.'/config';
    }
}
