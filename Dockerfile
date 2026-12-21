FROM eclipse-temurin:17-jdk-alpine AS builder

WORKDIR /app

COPY gradle gradle
COPY gradlew build.gradle settings.gradle ./
COPY src src/

RUN ./gradlew shadowJar --no-daemon

FROM alpine:3.25

ARG APP_VERSION=dev
ENV APP_VERSION=$APP_VERSION \
    JAVA_HOME=/opt/java/openjdk \
    LANG=en_US.UTF-8 \
    LANGUAGE=en_US:en \
    LC_ALL=en_US.UTF-8
ENV PATH="${JAVA_HOME}/bin:${PATH}"

RUN apk update \
    && apk upgrade --no-cache \
    && apk add --no-cache --upgrade \
        ca-certificates \
        gnupg \
        musl-locales \
        musl-locales-lang \
        tzdata \
        libssl3=3.5.10-r0 \
        libcrypto3=3.5.10-r0 \
        zlib=1.4-r0 \
        musl=1.2.6-r7 \
        busybox=1.38.0-r13 \
        busybox-binsh=1.38.0-r13 \
        ssl_client=1.38.0-r13 \
    && wget -O /tmp/openjdk.tar.gz \
        "https://github.com/adoptium/temurin17-binaries/releases/download/jdk-17.0.21.1%2B2/OpenJDK17U-jre_x64_alpine-linux_hotspot_17.0.21.1_2.tar.gz" \
    && wget -O /tmp/openjdk.tar.gz.sig \
        "https://github.com/adoptium/temurin17-binaries/releases/download/jdk-17.0.21.1%2B2/OpenJDK17U-jre_x64_alpine-linux_hotspot_17.0.21.1_2.tar.gz.sig" \
    && export GNUPGHOME="$(mktemp -d)" \
    && gpg --batch --keyserver keyserver.ubuntu.com --recv-keys 3B04D753C9050D9A5D343F39843C48A565F8F04B \
    && gpg --batch --verify /tmp/openjdk.tar.gz.sig /tmp/openjdk.tar.gz \
    && rm -rf "${GNUPGHOME}" /tmp/openjdk.tar.gz.sig \
    && echo "99fabb8e2517861fbbf1fc26103ee62240ec693340c4c7a812f7043e82acb203  /tmp/openjdk.tar.gz" | sha256sum -c - \
    && mkdir -p "$JAVA_HOME" \
    && tar --extract --file /tmp/openjdk.tar.gz --directory "$JAVA_HOME" --strip-components 1 --no-same-owner \
    && rm -f /tmp/openjdk.tar.gz \
    && java --version \
    && apk del --no-cache \
        gnupg \
        gpg \
        gpg-agent \
        gpgsm \
        dirmngr \
    && addgroup -g 1001 app \
    && adduser -u 1001 -G app -s /sbin/nologin -D app

WORKDIR /app

ENV PANOPTICUM_DB_PATH=/data/panopticum

RUN mkdir -p /data && chown -R 1001:1001 /data

COPY --from=builder --chown=1001:1001 /app/build/libs/panopticum-all.jar app.jar

USER 1001

EXPOSE 8080

HEALTHCHECK --interval=30s --timeout=3s --start-period=40s --retries=3 \
    CMD ["/bin/sh", "-c", "{ printf 'GET /actuator/health/liveness HTTP/1.0\\r\\n\\r\\n'; sleep 0.1; } | nc -w 3 127.0.0.1 8080 | grep -q 'HTTP/1.[01] 200'"]

ENTRYPOINT ["java", "-jar", "app.jar"]
