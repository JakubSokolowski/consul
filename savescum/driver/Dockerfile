FROM node:22-slim

WORKDIR /app
RUN printf '{"name":"consul-savescum-driver","private":true,"type":"module"}\n' > /app/package.json

COPY jakubsokolowski-savescum-0.1.0.tgz /tmp/savescum-sdk.tgz
RUN mkdir -p /app/node_modules/@jakubsokolowski/savescum \
    && tar -xzf /tmp/savescum-sdk.tgz --strip-components=1 -C /app/node_modules/@jakubsokolowski/savescum \
    && rm -f /tmp/savescum-sdk.tgz
COPY oracle.ts driver.ts /app/

ENTRYPOINT ["node", "--experimental-strip-types", "/app/driver.ts"]
