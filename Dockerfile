# Quarry server: one static binary on a minimal image.
#
#   docker build --build-arg VERSION=v1.2.3 -t quarry .
#
# The base images are named by tag. For reproducible release builds, pin
# each to its digest (image:tag@sha256:...), taken from `docker pull` or
# the registry, and update them deliberately.
FROM golang:1.26 AS build
ARG VERSION=dev
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags "-s -w -X main.version=${VERSION}" -o /quarry ./cmd/quarry
# The SQLite tier's home, owned by the image's nonroot user (65532); the
# distroless image has no shell to make it there.
RUN mkdir /data

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /quarry /quarry
COPY --from=build --chown=65532:65532 /data /data
# For SQLite, mount a volume here and set
# QUARRY_DATABASE_URL=sqlite:///data/quarry.db.
VOLUME /data
ENV QUARRY_ADDR=0.0.0.0:7700
EXPOSE 7700
# Ready means the server answers and reaches its database (GET /readyz).
HEALTHCHECK --interval=30s --timeout=5s --start-period=30s --retries=3 CMD ["/quarry", "healthcheck"]
ENTRYPOINT ["/quarry"]
CMD ["serve"]
