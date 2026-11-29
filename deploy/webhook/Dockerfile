FROM golang:1.25-alpine AS build
WORKDIR /src
COPY deploy/webhook/main.go .
RUN go mod init webhook && CGO_ENABLED=0 go build -trimpath -o /out/webhook .

FROM alpine:3.20
COPY --from=build /out/webhook /webhook
EXPOSE 8081
ENTRYPOINT ["/webhook"]
