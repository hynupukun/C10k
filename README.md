# C10K Echo Server (Linux epoll, C++14)

Single-threaded, edge-triggered epoll echo server + multi-connection load client.

## Build

```bash
# With CMake
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release && cmake --build build

# Or directly with g++
g++ -std=c++14 -O2 -o epoll_echo_server src/epoll_echo_server.cpp -lpthread
g++ -std=c++14 -O2 -o load_client src/load_client.cpp -lpthread
```

## Run Server

```bash
./epoll_echo_server [port] [max_events]
# default: port=9000  max_events=1024
```

Stats printed every 2 seconds: active connections, accepted, closed, bytes in/out.

## Run Load Client

```bash
./load_client [host] [port] [connections] [rounds] [interval_ms]
# default: 127.0.0.1 9000 1000 10 500
```

Example ? 10k connections, 5 rounds, 200ms interval:

```bash
./load_client 127.0.0.1 9000 10000 5 200
```

## Before Testing at Scale

```bash
# Raise file descriptor limit for current shell
ulimit -n 65535

# Or system-wide in /etc/security/limits.conf:
# * soft nofile 65535
# * hard nofile 65535
```

## Architecture

- **epoll edge-triggered** for client sockets ? minimal syscalls per event
- **Level-triggered** for listen socket ? simple accept drain loop
- Per-connection send buffer with EPOLLOUT backpressure handling
- Single-threaded event loop (extend with SO_REUSEPORT for multi-core)

## Next Steps

- Add multi-thread: one event loop per core with SO_REUSEPORT
- Add idle timeout (kick connections that don't send within N seconds)
- Add protocol framing (length-prefix or delimiter)
- Add latency histogram to load client
