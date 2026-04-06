FROM ubuntu:22.04

ENV DEBIAN_FRONTEND=noninteractive

RUN apt-get update && apt-get install -y \
    build-essential \
    cmake \
    libquickfix-dev \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

COPY . .

ARG BUILD_TYPE=Release

RUN mkdir build && cd build && cmake -DCMAKE_BUILD_TYPE=${BUILD_TYPE} .. && make -j

EXPOSE 5001 6000

CMD ["./build/server"]