ARG GO_VERSION=1.25.7

FROM golang:${GO_VERSION}-bookworm AS build

WORKDIR /src

COPY go.mod go.sum ./
RUN go mod download

COPY cmd ./cmd
COPY internal ./internal
COPY pkg ./pkg
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/ddm-cli ./cmd/cli

FROM debian:bookworm-slim

COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/
COPY --from=build /out/ddm-cli /usr/local/bin/ddm-cli

RUN addgroup --system ddm \
	&& mkdir -p /data \
	&& adduser --system --ingroup ddm --home /data ddm \
	&& chown -R ddm:ddm /data

USER ddm
WORKDIR /data

VOLUME ["/data"]
EXPOSE 23708/tcp 23708/udp 8080/tcp

ENTRYPOINT ["ddm-cli"]
CMD ["-workdir", "/data", "-http", "-http-addr", "0.0.0.0:8080", "-p2p-addr", "/ip4/0.0.0.0/tcp/23708"]
