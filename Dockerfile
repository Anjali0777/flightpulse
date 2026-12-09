FROM golang:1.23-bookworm AS build
WORKDIR /src
COPY go.mod ./
RUN go mod download
COPY cmd ./cmd
COPY internal ./internal
RUN CGO_ENABLED=0 go build -mod=mod -trimpath -o /flightpulse ./cmd/api
FROM debian:bookworm-slim
COPY --from=build /flightpulse /usr/local/bin/flightpulse
USER 65532:65532
EXPOSE 8080
ENTRYPOINT ["flightpulse"]
