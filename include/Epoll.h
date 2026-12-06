#ifndef EPOLL_H
#define EPOLL_H
#include <cstddef>
#include<sys/socket.h>
#include<sys/epoll.h>
#include<errno.h>
#include<stdio.h>
#include<sys/types.h>
#include<unistd.h>
#include<netinet/in.h>
#include<fcntl.h>
#include<string.h>
#include<string>
#include<arpa/inet.h>
#include"ThreadPool.h"
#include <Message.h>
#include <csignal>
#include"Logger.h"
#include <unordered_set>
#include<sys/eventfd.h>
#include "net/Connection.h"
#include<Donequeue.h>
#include<atomic>
#include <pthread.h>
#include <time.h>
#include <csignal>
#include <netinet/tcp.h>
#include<fcntl.h>
class Epoll{
    public:
    Epoll(); 
    ~Epoll();
    bool start(int port);//创建变量函数
    void set_handler(std::function<std::string (const std::string&)> message_handler);
    void set_bind_ip(const std::string& ip) { bind_ip_ = ip; }
    private:
    Donequeue done;
    ThreadPool epoll_poll;//线程池
    std::atomic<bool> stopping=false;
    int idle_fd;
    int  set_nonblocking(int fd);//阻塞函数
    int  create_fd(int a); //套接字函数，a为端口号
    void addevent(int fd, int event,int cancelevent);
    void onaccept(int fd);
    void onclose(int fd);
    void ondone();
   static void on_signal(int signo);
    int epfd;
    int m_listen;
    struct epoll_event ev64[512];
    struct sockaddr_in client_addr;
    std::unordered_map<int, net::Connection> status;
    socklen_t client_len;
    struct epoll_event ev;//兴趣列表
    struct epoll_event ev_wake;
    std::function<std::string (const std::string&)> message_handler;
    std::string bind_ip_;
    uint64_t conn_id=0;
};
#endif