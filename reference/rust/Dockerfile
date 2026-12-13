# One static binary on a distroless base.
FROM rust:1-bookworm AS build
WORKDIR /src
COPY . .
RUN cargo build --release --locked

FROM gcr.io/distroless/cc-debian12
COPY --from=build /src/target/release/quarry /usr/local/bin/quarry
ENV QUARRY_DATA=/data QUARRY_ADDR=0.0.0.0:7700
VOLUME /data
EXPOSE 7700
ENTRYPOINT ["/usr/local/bin/quarry"]
CMD ["serve"]
