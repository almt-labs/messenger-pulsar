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
php vendor/bin/php-cs-fixer -vvv check;
php vendor/bin/phpstan -vvv analyse;
```
