FROM rust:1.95-slim-bookworm AS build
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY src src
RUN cargo build --release --locked --bin keygate

FROM gcr.io/distroless/cc-debian12:nonroot
COPY --from=build /src/target/release/keygate /usr/local/bin/keygate
EXPOSE 8080
ENTRYPOINT ["keygate"]
CMD ["serve", "--config", "/etc/keygate/keygate.toml"]
