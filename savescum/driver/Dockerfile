FROM node:22-slim

WORKDIR /app
RUN printf '{"name":"consul-savescum-driver","private":true,"type":"module"}\n' > /app/package.json

COPY savescum.ts /app/savescum.ts
COPY driver.ts /app/driver.ts

ENTRYPOINT ["node", "--experimental-strip-types", "/app/driver.ts"]
