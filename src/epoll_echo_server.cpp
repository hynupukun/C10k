/*
 * C10K Echo Server ? Linux epoll, single-threaded event loop
 *
 * Architecture:
 *   - One non-blocking listen socket
 *   - epoll level-triggered for accept, edge-triggered for client I/O
 *   - Per-connection send buffer to handle partial writes
 *   - Single thread handles all I/O (can be extended to multi-thread with SO_REUSEPORT)
 *
 * Build:
 *   g++ -std=c++14 -O2 -o epoll_echo_server epoll_echo_server.cpp -lpthread
 *
 * Run:
 *   ./epoll_echo_server [port] [max_events]
 *   default: port=9000, max_events=1024
 */

#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <signal.h>
#include <sys/epoll.h>
#include <sys/socket.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

// „Ÿ„Ÿ„Ÿ Utility „Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ

static bool SetNonBlocking(int fd) {
    int flags = fcntl(fd, F_GETFL, 0);
    if (flags == -1) return false;
    return fcntl(fd, F_SETFL, flags | O_NONBLOCK) != -1;
}

static void SetTcpNoDelay(int fd) {
    int yes = 1;
    setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &yes, sizeof(yes));
}

// „Ÿ„Ÿ„Ÿ Per-connection state „Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ

struct Connection {
    int fd = -1;
    std::vector<char> sendBuf;  // pending outbound data
};

// „Ÿ„Ÿ„Ÿ Stats „Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ

struct Stats {
    uint64_t totalAccepted = 0;
    uint64_t totalClosed = 0;
    uint64_t bytesIn = 0;
    uint64_t bytesOut = 0;
};

// „Ÿ„Ÿ„Ÿ Globals „Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ

static std::atomic<bool> gRunning{true};

static void SignalHandler(int) {
    gRunning.store(false, std::memory_order_relaxed);
}

// „Ÿ„Ÿ„Ÿ Server „Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ

class EpollEchoServer {
public:
    EpollEchoServer(uint16_t port, int maxEvents)
        : port_(port), maxEvents_(maxEvents) {}

    ~EpollEchoServer() {
        if (epollFd_ >= 0) close(epollFd_);
        if (listenFd_ >= 0) close(listenFd_);
        for (auto& kv : conns_) {
            close(kv.first);
        }
    }

    bool Init() {
        listenFd_ = socket(AF_INET, SOCK_STREAM, 0);
        if (listenFd_ < 0) {
            perror("socket");
            return false;
        }

        int opt = 1;
        setsockopt(listenFd_, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));
        setsockopt(listenFd_, SOL_SOCKET, SO_REUSEPORT, &opt, sizeof(opt));

        sockaddr_in addr{};
        addr.sin_family = AF_INET;
        addr.sin_addr.s_addr = htonl(INADDR_ANY);
        addr.sin_port = htons(port_);

        if (bind(listenFd_, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) < 0) {
            perror("bind");
            return false;
        }

        if (listen(listenFd_, SOMAXCONN) < 0) {
            perror("listen");
            return false;
        }

        if (!SetNonBlocking(listenFd_)) {
            perror("fcntl listen");
            return false;
        }

        epollFd_ = epoll_create1(0);
        if (epollFd_ < 0) {
            perror("epoll_create1");
            return false;
        }

        epoll_event ev{};
        ev.events = EPOLLIN;  // level-triggered for accept
        ev.data.fd = listenFd_;
        if (epoll_ctl(epollFd_, EPOLL_CTL_ADD, listenFd_, &ev) < 0) {
            perror("epoll_ctl listen");
            return false;
        }

        events_.resize(maxEvents_);
        printf("[server] listening on 0.0.0.0:%u\n", port_);
        return true;
    }

    void Run() {
        auto lastStats = std::chrono::steady_clock::now();

        while (gRunning.load(std::memory_order_relaxed)) {
            int n = epoll_wait(epollFd_, events_.data(), maxEvents_, 500 /*ms timeout*/);
            if (n < 0) {
                if (errno == EINTR) continue;
                perror("epoll_wait");
                break;
            }

            for (int i = 0; i < n; ++i) {
                int fd = events_[i].data.fd;
                uint32_t ev = events_[i].events;

                if (fd == listenFd_) {
                    HandleAccept();
                } else {
                    if (ev & (EPOLLERR | EPOLLHUP)) {
                        CloseConn(fd);
                        continue;
                    }
                    if (ev & EPOLLIN) {
                        HandleRead(fd);
                    }
                    if (ev & EPOLLOUT) {
                        HandleWrite(fd);
                    }
                }
            }

            // Print stats every 2 seconds
            auto now = std::chrono::steady_clock::now();
            if (now - lastStats >= std::chrono::seconds(2)) {
                PrintStats();
                lastStats = now;
            }
        }

        printf("[server] shutting down, closing %zu connections\n", conns_.size());
    }

private:
    void HandleAccept() {
        // Accept as many as possible in one go (edge-style drain)
        while (true) {
            sockaddr_in clientAddr{};
            socklen_t len = sizeof(clientAddr);
            int clientFd = accept4(listenFd_, reinterpret_cast<sockaddr*>(&clientAddr), &len, SOCK_NONBLOCK);
            if (clientFd < 0) {
                if (errno == EAGAIN || errno == EWOULDBLOCK) break;
                perror("accept4");
                break;
            }

            SetTcpNoDelay(clientFd);

            epoll_event ev{};
            ev.events = EPOLLIN | EPOLLET;  // edge-triggered read
            ev.data.fd = clientFd;
            if (epoll_ctl(epollFd_, EPOLL_CTL_ADD, clientFd, &ev) < 0) {
                perror("epoll_ctl add client");
                close(clientFd);
                continue;
            }

            Connection conn;
            conn.fd = clientFd;
            conns_[clientFd] = std::move(conn);
            stats_.totalAccepted++;
        }
    }

    void HandleRead(int fd) {
        auto it = conns_.find(fd);
        if (it == conns_.end()) return;

        Connection& conn = it->second;
        char buf[4096];

        // Edge-triggered: read until EAGAIN
        while (true) {
            ssize_t n = read(fd, buf, sizeof(buf));
            if (n > 0) {
                stats_.bytesIn += static_cast<uint64_t>(n);
                // Echo: append to send buffer
                conn.sendBuf.insert(conn.sendBuf.end(), buf, buf + n);
            } else if (n == 0) {
                // Peer closed
                CloseConn(fd);
                return;
            } else {
                if (errno == EAGAIN || errno == EWOULDBLOCK) break;
                CloseConn(fd);
                return;
            }
        }

        // Try to flush immediately
        FlushWrite(fd, conn);
    }

    void HandleWrite(int fd) {
        auto it = conns_.find(fd);
        if (it == conns_.end()) return;
        FlushWrite(fd, it->second);
    }

    void FlushWrite(int fd, Connection& conn) {
        while (!conn.sendBuf.empty()) {
            ssize_t n = write(fd, conn.sendBuf.data(), conn.sendBuf.size());
            if (n > 0) {
                stats_.bytesOut += static_cast<uint64_t>(n);
                conn.sendBuf.erase(conn.sendBuf.begin(), conn.sendBuf.begin() + n);
            } else {
                if (errno == EAGAIN || errno == EWOULDBLOCK) {
                    // Register for EPOLLOUT to resume later
                    epoll_event ev{};
                    ev.events = EPOLLIN | EPOLLOUT | EPOLLET;
                    ev.data.fd = fd;
                    epoll_ctl(epollFd_, EPOLL_CTL_MOD, fd, &ev);
                    return;
                }
                CloseConn(fd);
                return;
            }
        }

        // All data sent, stop watching EPOLLOUT
        epoll_event ev{};
        ev.events = EPOLLIN | EPOLLET;
        ev.data.fd = fd;
        epoll_ctl(epollFd_, EPOLL_CTL_MOD, fd, &ev);
    }

    void CloseConn(int fd) {
        epoll_ctl(epollFd_, EPOLL_CTL_DEL, fd, nullptr);
        close(fd);
        conns_.erase(fd);
        stats_.totalClosed++;
    }

    void PrintStats() {
        printf("[stats] active=%zu accepted=%lu closed=%lu in=%lu out=%lu\n",
               conns_.size(),
               stats_.totalAccepted,
               stats_.totalClosed,
               stats_.bytesIn,
               stats_.bytesOut);
    }

    uint16_t port_;
    int maxEvents_;
    int listenFd_ = -1;
    int epollFd_ = -1;

    std::vector<epoll_event> events_;
    std::unordered_map<int, Connection> conns_;
    Stats stats_{};
};

// „Ÿ„Ÿ„Ÿ main „Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ„Ÿ

int main(int argc, char** argv) {
    uint16_t port = 9000;
    int maxEvents = 1024;

    if (argc >= 2) port = static_cast<uint16_t>(std::atoi(argv[1]));
    if (argc >= 3) maxEvents = std::atoi(argv[2]);

    signal(SIGINT, SignalHandler);
    signal(SIGTERM, SignalHandler);
    signal(SIGPIPE, SIG_IGN);  // ignore broken pipe

    EpollEchoServer server(port, maxEvents);
    if (!server.Init()) {
        return 1;
    }

    server.Run();
    return 0;
}
