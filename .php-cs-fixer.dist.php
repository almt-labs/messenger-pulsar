<?php

return (new PhpCsFixer\Config())
    ->setRules([
        '@Symfony' => true,
        // Keeps multi-line throws as written, so lines can stay within the 120-character limit.
        'single_line_throw' => false,
    ])
    ->setFinder(
        (new PhpCsFixer\Finder())
            ->in([
                __DIR__.'/bin',
                __DIR__.'/src',
                __DIR__.'/tests',
                __DIR__.'/messenger-pulsar-bundle/config',
                __DIR__.'/messenger-pulsar-bundle/src',
            ])
    )
;
