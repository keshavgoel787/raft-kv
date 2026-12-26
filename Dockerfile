# Build a static binary, then ship it alone in a distroless image: no shell,
# no package manager, runs as a non-root user.
FROM golang:1.27 AS build
WORKDIR /src
COPY go.mod ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /raftkv ./cmd/raftkv

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /raftkv /raftkv
EXPOSE 8080
ENTRYPOINT ["/raftkv", "-demo", "-ui", "8080"]
