FROM golang:1.26.2-alpine3.23 AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY cmd/ cmd/
COPY internal/ internal/
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /go-stream-analytics ./cmd/go-stream-analytics

FROM scratch
COPY --from=build /go-stream-analytics /go-stream-analytics
USER 65532:65532
EXPOSE 8080
ENTRYPOINT ["/go-stream-analytics"]
