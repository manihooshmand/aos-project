FROM ubuntu:22.04
ENV DEBIAN_FRONTEND=noninteractive
RUN apt-get update && apt-get install -y --no-install-recommends \
        build-essential libhiredis-dev libmongoc-dev libbson-dev pkg-config \
    && rm -rf /var/lib/apt/lists/*
COPY service.cpp /tmp/service.cpp
# libmongoc/libbson on Ubuntu install headers under /usr/include/libmongoc-1.0
# and /usr/include/libbson-1.0, so we need the -I flags (pkg-config provides them).
RUN g++ -std=c++17 -O2 -o /usr/local/bin/svc /tmp/service.cpp \
        $(pkg-config --cflags libmongoc-1.0 libbson-1.0) \
        -lhiredis $(pkg-config --libs libmongoc-1.0 libbson-1.0) -lpthread
CMD ["sh", "-c", "exec svc ${MODE:-echo}"]
