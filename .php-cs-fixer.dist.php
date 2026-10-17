<?php

return (new PhpCsFixer\Config())
    ->setRules([
        '@Symfony' => true,
    ])
    ->setFinder(
        (new PhpCsFixer\Finder())
            ->in([
                __DIR__.'/bin',
                __DIR__.'/src',
                __DIR__.'/messenger-pulsar-bundle/src',
                __DIR__.'/messenger-pulsar-bundle/tests',
            ])
    )
;
