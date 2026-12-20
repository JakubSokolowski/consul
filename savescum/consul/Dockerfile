FROM golang:1.26-bookworm AS build

ENV CGO_ENABLED=0
ENV GOTOOLCHAIN=auto

WORKDIR /cov
COPY savescum/consul/cov/ ./
RUN go build -o /opt/savescum/savescum-go-cov ./cmd/savescum-go-cov \
    && cp "$(go list -export -f '{{.Export}}' savescum.dev/cov/runtime)" /opt/savescum/savescumcov.a

WORKDIR /src
COPY go.mod go.sum ./
COPY api/go.mod api/go.sum ./api/
COPY envoyextensions/go.mod envoyextensions/go.sum ./envoyextensions/
COPY proto-public/go.mod proto-public/go.sum ./proto-public/
COPY sdk/go.mod sdk/go.sum ./sdk/
COPY troubleshoot/go.mod troubleshoot/go.sum ./troubleshoot/
RUN go mod download

COPY . .
RUN SAVESCUM_GO_COV_PREFIX="github.com/hashicorp/" \
    SAVESCUM_GO_COV_RUNTIME_ARCHIVE="/opt/savescum/savescumcov.a" \
    go build -toolexec="/opt/savescum/savescum-go-cov" -ldflags="-s -w" -o /usr/local/bin/consul .

FROM alpine:3.21

RUN apk add --no-cache ca-certificates tzdata wget curl \
    && mkdir -p /consul/data /consul/config \
    && { test -e /etc/nsswitch.conf || echo 'hosts: files dns' > /etc/nsswitch.conf; }

COPY --from=build /usr/local/bin/consul /bin/consul
COPY savescum/consul/server.json /consul/config/server.json

EXPOSE 8300 8301 8301/udp 8302 8302/udp 8500 8600 8600/udp
ENTRYPOINT ["/bin/consul"]
