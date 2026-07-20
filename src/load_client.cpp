/*
 * C10K Load Client ? Linux
 *
 * Opens many TCP connections to the server, sends periodic pings,
 * and reads back echoes. Reports connect time and echo success rate.
 *
 * Build:
 *   g++ -std=c++14 -O2 -o load_client load_client.cpp -lpthread
 *
 * Run:
 *   ./load_client [host] [port] [connections] [rounds] [interval_ms]
 *   default: 127.0.0.1 9000 1000 10 500
 */

#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <sys/epoll.h>
#include <sys/socket.h>
#include <unistd.h>

#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <string>
#include <thread>
#include <vector>

// „Ÿ„Ÿ„Ÿ Config „Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ

struct Config {
    std::string host = "127.0.0.1";
    uint16_t port = 9000;
    int connections = 1000;
    int rounds = 10;
    int intervalMs = 500;
};

// „Ÿ„Ÿ„Ÿ Helpers „Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ

static int ConnectOne(const std::string& host, uint16_t port) {
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) return -1;

    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(port);
    if (inet_pton(AF_INET, host.c_str(), &addr.sin_addr) != 1) {
        close(fd);
        return -1;
    }

    if (connect(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) < 0) {
        close(fd);
        return -1;
    }

    int yes = 1;
    setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &yes, sizeof(yes));
    return fd;
}

// „Ÿ„Ÿ„Ÿ main „Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ

int main(int argc, char** argv) {
    Config cfg;

    if (argc >= 2) cfg.host = argv[1];
    if (argc >= 3) cfg.port = static_cast<uint16_t>(std::atoi(argv[2]));
    if (argc >= 4) cfg.connections = std::atoi(argv[3]);
    if (argc >= 5) cfg.rounds = std::atoi(argv[4]);
    if (argc >= 6) cfg.intervalMs = std::atoi(argv[5]);

    // „Ÿ„Ÿ Phase 1: Connect „Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ

    std::vector<int> fds;
    fds.reserve(cfg.connections);

    auto t0 = std::chrono::steady_clock::now();

    for (int i = 0; i < cfg.connections; ++i) {
        int fd = ConnectOne(cfg.host, cfg.port);
        if (fd < 0) {
            fprintf(stderr, "[client] connect failed at #%d: %s\n", i, strerror(errno));
            break;
        }
        fds.push_back(fd);

        if ((i + 1) % 1000 == 0) {
            printf("[client] connected %d\n", i + 1);
        }
    }

    auto t1 = std::chrono::steady_clock::now();
    auto connectMs = std::chrono::duration_cast<std::chrono::milliseconds>(t1 - t0).count();
    printf("[client] connected %zu/%d in %ld ms\n", fds.size(), cfg.connections, connectMs);

    if (fds.empty()) {
        return 1;
    }

    // „Ÿ„Ÿ Phase 2: Send/Recv rounds „Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ

    const char payload[] = "ping";
    const int payloadLen = 4;
    char recvBuf[64];

    uint64_t echoOk = 0;
    uint64_t echoFail = 0;

    auto t2 = std::chrono::steady_clock::now();

    for (int r = 0; r < cfg.rounds; ++r) {
        // Send to all
        for (int fd : fds) {
            ssize_t sent = write(fd, payload, payloadLen);
            if (sent != payloadLen) {
                echoFail++;
                continue;
            }
        }

        // Small delay to let server process
        std::this_thread::sleep_for(std::chrono::milliseconds(cfg.intervalMs));

        // Recv from all
        for (int fd : fds) {
            ssize_t got = read(fd, recvBuf, sizeof(recvBuf));
            if (got == payloadLen && memcmp(recvBuf, payload, payloadLen) == 0) {
                echoOk++;
            } else {
                echoFail++;
            }
        }
    }

    auto t3 = std::chrono::steady_clock::now();
    auto testMs = std::chrono::duration_cast<std::chrono::milliseconds>(t3 - t2).count();

    printf("[client] rounds=%d echoOk=%lu echoFail=%lu elapsed=%ld ms\n",
           cfg.rounds, echoOk, echoFail, testMs);

    // „Ÿ„Ÿ Cleanup „Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ

    for (int fd : fds) {
        close(fd);
    }

    return 0;
}
