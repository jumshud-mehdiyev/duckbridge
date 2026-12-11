FROM postgres:15.20-bookworm@sha256:0cb925629e7eb35c77276f3165440d1670c35c2ddbe92b346c579299b75a520f
COPY --chmod=0444 seed.sql /docker-entrypoint-initdb.d/01-seed.sql
