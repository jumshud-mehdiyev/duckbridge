FROM postgres:15.20-bookworm@sha256:0cb925629e7eb35c77276f3165440d1670c35c2ddbe92b346c579299b75a520f AS headers
FROM debian:bookworm-slim@sha256:e67eeead736ff7bbe258ef088bff683635c561b1fcfefad0806c1df4ab49ce0e AS build
RUN apt-get update && apt-get install -y --no-install-recommends build-essential postgresql-server-dev-15
WORKDIR /fdw
COPY . .
RUN /usr/lib/postgresql/15/bin/pg_config --version | grep '^PostgreSQL 15\.' \
    && make USE_PGXS=1 PG_CONFIG=/usr/lib/postgresql/15/bin/pg_config with_llvm=no -j2 \
    && mkdir /artifacts \
    && cp duckdb_fdw.so libduckdb.so duckdb_fdw.control duckdb_fdw--2.0.2.sql /artifacts/
FROM headers AS verify
COPY --from=build /artifacts/ /usr/lib/postgresql/15/lib/
RUN ldd /usr/lib/postgresql/15/lib/duckdb_fdw.so | tee /dependency-report \
    && grep '/usr/lib/postgresql/15/lib/libduckdb.so' /dependency-report \
    && ! grep 'not found' /dependency-report
FROM scratch
COPY --from=verify /dependency-report /
COPY --from=build /artifacts/ /
