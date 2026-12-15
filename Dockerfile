# Quarry server: one static binary on a minimal image.
#
#   docker build --build-arg VERSION=v1.2.3 -t quarry .
#
# The base images are pinned by digest (the multi-platform index, read
# from the registries on 2026-12-15), so a build uses exactly the images
# reviewed, not whatever the tag points at today. The tag stays for
# readers. To update, take the new digest from the registry, for example
# `docker buildx imagetools inspect golang:1.26`, and change both lines
# deliberately.
FROM golang:1.26@sha256:5f240956f965ebed294243ca174e775f8357e25d3a7bce8923d69c0909b08f7f AS build
ARG VERSION=dev
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags "-s -w -X main.version=${VERSION}" -o /quarry ./cmd/quarry
# The SQLite tier's home, owned by the image's nonroot user (65532); the
# distroless image has no shell to make it there.
RUN mkdir /data

FROM gcr.io/distroless/static-debian12:nonroot@sha256:afa5c872c891853ca7fcf1f12c3edb23f7eeef36189728842dd51042ff57f7ab
COPY --from=build /quarry /quarry
COPY --from=build --chown=65532:65532 /data /data
# For SQLite, mount a volume here and set
# QUARRY_DATABASE_URL=sqlite:///data/quarry.db.
VOLUME /data
# A variable wins over a settings file: change the address with
# QUARRY_ADDR, or set QUARRY_ADDR= (empty) to let server.addr decide.
ENV QUARRY_ADDR=0.0.0.0:7700
EXPOSE 7700
# Ready means the server answers and reaches its database (GET /readyz).
HEALTHCHECK --interval=30s --timeout=5s --start-period=30s --retries=3 CMD ["/quarry", "healthcheck"]
ENTRYPOINT ["/quarry"]
CMD ["serve"]
