1. Explain that can be install using Make and Docker, or native php with extra libraries.

Lint using make:

``` bash
make lint
```

Lint using PHP and Symfony CLI localy:

``` bash
#requirements:
symfony local:check:requirements;

#security:
composer audit -vvv;
symfony local:check:security;

# lint:
php vendor/bin/php-cs-fixer -vvv check --diff;
php vendor/bin/phpstan -vvv analyse;
```

Debug using Xdebug:

Xdebug runs in `debug` mode by default (`XDEBUG_MODE` in `.env.dev`), and `make test` uses `debug,coverage`. 

Every PHP process tries to connect to the IDE on port 9003. To step through the code, start listening in your IDE; 
when the IDE is not listening, the script runs normally.

- VS Code: use the "Listen for Xdebug (Docker)" configuration in `.vscode/launch.json` (requires the PHP Debug extension).
- PhpStorm: in Settings > PHP > Servers, create a server named `messenger-pulsar` (the `PHP_IDE_CONFIG` value in `compose.yaml`) with path mappings enabled, mapping the project root to `/app`.


