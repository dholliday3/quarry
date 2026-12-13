# Quarry server: one static binary on a minimal image.
FROM golang:1.26 AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags "-s -w" -o /quarry ./cmd/quarry

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /quarry /quarry
ENV QUARRY_ADDR=0.0.0.0:7700
EXPOSE 7700
ENTRYPOINT ["/quarry"]
CMD ["serve"]
