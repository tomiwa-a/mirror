FROM golang:1.26-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags '-s -w' -o /out/mirror ./cmd/mirror
RUN mkdir /data

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/mirror /mirror
COPY --from=build --chown=65532:65532 /data /data
USER nonroot
ENTRYPOINT ["/mirror"]
