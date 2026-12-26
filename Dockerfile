FROM golang:1.27.5 AS build

WORKDIR /src
COPY go.mod go.sum* ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/temporal-mongodb ./cmd/temporal-mongodb

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/temporal-mongodb /usr/local/bin/temporal-mongodb
USER nonroot:nonroot
ENTRYPOINT ["/usr/local/bin/temporal-mongodb"]
