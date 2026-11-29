FROM golang:1.24-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -o /out/webhook ./deploy/webhook

FROM alpine:3.20
COPY --from=build /out/webhook /webhook
EXPOSE 8081
ENTRYPOINT ["/webhook"]
