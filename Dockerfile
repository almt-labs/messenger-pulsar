FROM php:8.2.34-cli-trixie AS app_dev

RUN apt-get update -y \
    # symfony-cli
    && curl -1sLf 'https://dl.cloudsmith.io/public/symfony/stable/setup.deb.sh' | bash \
    && apt-get install -y symfony-cli \
    # composer requirements
    && apt-get install -y git unzip libzip-dev \
    # libraries
    && docker-php-ext-install \
    -j$(nproc) \
    bcmath \
    zip \
    # clear
    && apt-get clean \
    && rm --recursive --force --verbose /var/lib/apt/lists/* /tmp/* /var/tmp/* \
    && true

COPY --from=composer:2 /usr/bin/composer /usr/bin/composer

WORKDIR /app

# User permissions
ARG HOST_UID
ARG HOST_GID

RUN usermod -u ${HOST_UID} www-data \
    && groupmod -g ${HOST_GID} www-data \
    && chown --recursive www-data:www-data /var/www \
    && true

USER www-data:www-data
