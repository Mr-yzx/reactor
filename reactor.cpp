#include <sys/epoll.h>
#include <sys/socket.h>
#include <stdio.h>
#include <netinet/in.h>
#include <netinet/ip.h>
#include <arpa/inet.h>
#include <errno.h>
#include <string.h>
#include <stdlib.h>
#include <unistd.h>
#include <fcntl.h>

#define MAX_EPOLL_EVENT 1024
#define BUFF_SIZE       1024

#define NO_EVENT 0
#define ACCEPT_EVENT 1
#define READ_EVENT 2
#define WRITE_EVENT 3

#define exitif(cond, err_str) \
    do {\
        if (cond) {\
            printf("%s: %s(code:%d)\n", err_str, strerror(errno), errno);\
            break;\
        }\
    } while (0)

typedef int (*event_callback)(int fd, int events, void *args);

typedef struct user_data_t
{
    int fd;
    uint32_t events;
    void *args;

    event_callback accept_cb;
    event_callback read_cb;
    event_callback write_cb;

    char send_buff[BUFF_SIZE];
    char recv_buff[BUFF_SIZE];
    int send_buff_len;
    int recv_buff_len;
} user_data;

typedef struct user_data_block_t
{
    struct user_data_block_t *next;
    user_data *data;
} user_data_block;

typedef struct reactor_event_t
{
    int listen_fd;
    int epoll_fd;
    user_data_block *data_block;
} reactor_event;

void reactor_set_event(int fd, int event_type, void *args);
void reactor_del_event(int fd, int event_type, void *args);

int set_nonblock(int fd)
{
    return fcntl(fd, F_SETFL, fcntl(fd, F_GETFL) | O_NONBLOCK);
}

int reactor_init(int port)
{
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    exitif(fd == -1, "socket");

    int ret = set_nonblock(fd);
    exitif(ret == -1, "set_nonblock");

    struct sockaddr_in local_addr;
    int addr_len = sizeof(struct sockaddr_in);

    memset(&local_addr, 0, addr_len);
    local_addr.sin_family = AF_INET;
    local_addr.sin_addr.s_addr = htonl(INADDR_ANY);
    local_addr.sin_port = htons(port);

    ret = bind(fd, (struct sockaddr *)&local_addr, addr_len);
    exitif(ret == -1, "bind");

    ret = listen(fd, 16);
    exitif(ret == -1, "listen");
    return fd;
}

user_data *reactor_get_user_data(reactor_event *reactor, int fd)
{
    if (!reactor || !reactor->data_block)
    {
        return NULL;
    }

    user_data_block *block = reactor->data_block;
    user_data_block *prev = NULL;
    int index = fd / MAX_EPOLL_EVENT;

    while (index >= 0)
    {
        if (!block)
        {
            block = (user_data_block *)calloc(sizeof(user_data_block), 1);
            block->next = NULL;
            block->data = (user_data *)calloc(sizeof(user_data), 1);
            if (!block->data)
            {
                free(block);
                block = NULL;
                close(reactor->epoll_fd);
                exitif(1, "calloc user_data_block");
            }

            if (prev)
            {
                prev->next = block;
            }
        }

        prev = block;
        block = block->next;
        --index;
    }

    return &prev->data[fd % MAX_EPOLL_EVENT];
}

reactor_event *reactor_create()
{
    reactor_event *reactor = (reactor_event *)calloc(sizeof(reactor_event), 1);
    reactor->epoll_fd = epoll_create(16);
    reactor->data_block = (user_data_block *)calloc(sizeof(user_data_block), 1);
    if (!reactor->data_block)
    {
        close(reactor->epoll_fd);
        exitif(1, "calloc user_data_block");
    }
    reactor->data_block->next = NULL;
    reactor->data_block->data = (user_data *)calloc(sizeof(user_data), 1);

    if (!reactor->data_block->data)
    {
        free(reactor->data_block);
        reactor->data_block = NULL;
        close(reactor->epoll_fd);
        exitif(1, "calloc user_data");
    }

    return reactor;
}

int reactor_accept_cb(int fd, int events, void *args)
{
    struct sockaddr_in peer_addr;
    memset(&peer_addr, 0, sizeof(struct sockaddr_in));
    socklen_t peer_addr_len = sizeof(peer_addr);

    int client_fd = accept(fd, (struct sockaddr *)&peer_addr, (socklen_t *)&peer_addr_len);
    exitif (client_fd == -1, "accept");

    int ret = set_nonblock(client_fd);

    printf("new connection from fd: %d, address: %s:%d\n", client_fd, inet_ntoa(peer_addr.sin_addr), ntohs(peer_addr.sin_port));

    reactor_set_event(client_fd, READ_EVENT, args);

    return 0;
}

int reactor_read_cb(int fd, int events, void *args)
{
    reactor_event *reactor = (reactor_event *)args;

    user_data *user_data = reactor_get_user_data(reactor, fd);

    char *recv_buff = user_data->recv_buff;
    int len = recv(fd, recv_buff, BUFF_SIZE, 0);
    if (len < 0)
    {
        return -1;
    }
    else if (len == 0)
    {
        reactor_del_event(fd, 0, args);
        close(fd);
    }
    else
    {
        recv_buff[len] = '\0';
        printf("recv from fd: %d, data: %s\n", fd, recv_buff);

        char *send_buff = user_data->send_buff;
        user_data->send_buff_len = len;
        user_data->recv_buff_len = len;

        memcpy(send_buff, recv_buff, len);
        reactor_set_event(fd, WRITE_EVENT, args);
    }

    return 0;
}

int reactor_write_cb(int fd, int events, void *args)
{
    reactor_event *reactor = (reactor_event *)args;

    user_data *user_data = reactor_get_user_data(reactor, fd);

    int send_buff_len = user_data->send_buff_len;
    char *send_buff = user_data->send_buff;
    send_buff[send_buff_len] = '\0';

    int len = send(fd, send_buff, send_buff_len, 0);
    if (len < 0)
    {
        return -1;
    }
    else if (len == 0)
    {
        printf("peer closed\n");
        reactor_del_event(fd, 0, args);
        close(fd);
    }
    else
    {
        reactor_set_event(fd, READ_EVENT, args);
    }

    return 0;
}

void reactor_set_event(int fd, int events, void *args)
{
    struct epoll_event watch_events = {0};
    reactor_event *reactor = (reactor_event *)args;
    user_data *user_data = reactor_get_user_data(reactor, fd);

    user_data->fd = fd;
    user_data->args = args;

    if (events == ACCEPT_EVENT)
    {
        watch_events.events = EPOLLIN;
        user_data->accept_cb = reactor_accept_cb;
    }
    else if (events == READ_EVENT)
    {
        watch_events.events = EPOLLIN;
        user_data->read_cb = reactor_read_cb;
    }
    else if (events == WRITE_EVENT)
    {
        watch_events.events = EPOLLOUT;
        user_data->write_cb = reactor_write_cb;
    }

    watch_events.data.ptr = user_data;

    if (user_data->events == NO_EVENT)
    {
        int ret = epoll_ctl(reactor->epoll_fd, EPOLL_CTL_ADD, fd, &watch_events);
        exitif(ret == -1, "epoll_ctl");
    }
    else
    {
        int ret = epoll_ctl(reactor->epoll_fd, EPOLL_CTL_MOD, fd, &watch_events);
        exitif(ret == -1, "epoll_ctl");
    }
    user_data->events = events;
}

void reactor_del_event(int fd, int events, void *args)
{
    struct epoll_event watch_events = {0};
    reactor_event *reactor = (reactor_event *)args;

    user_data *user_data = reactor_get_user_data(reactor, fd);
    user_data->events = NO_EVENT;

    int ret = epoll_ctl(reactor->epoll_fd, EPOLL_CTL_DEL, fd, &watch_events);
    exitif(ret == -1, "epoll_ctl");
}

int reactor_create_server(int port, void *args)
{
    reactor_event *reactor = (reactor_event *)args;
    reactor->listen_fd = reactor_init(port);
    reactor_set_event(reactor->listen_fd, ACCEPT_EVENT, args);
}

void reactor_loop(void *args)
{
    reactor_event *reactor = (reactor_event *)args;

    struct epoll_event ready_events[MAX_EPOLL_EVENT] = {0};
    while (1)
    {
        int count = epoll_wait(reactor->epoll_fd, ready_events, MAX_EPOLL_EVENT, 3000);
        if (count < 0)
        {
            if (errno == EINTR)
            {
                continue;
            }
            exitif(count == -1, "epoll_wait");
        }
        for (int i = 0; i < count; ++i)
        {
            user_data *data = (user_data *)ready_events[i].data.ptr;
            int fd = data->fd;

            if (data->events == ACCEPT_EVENT)
            {
                data->accept_cb(fd, 0, reactor);
            }
            else
            {
                if (ready_events[i].events & EPOLLIN)
                {
                    data->read_cb(fd, 0, reactor);
                }
                if (ready_events[i].events & EPOLLOUT)
                {
                    data->write_cb(fd, 0, reactor);
                }
            }
        }
    }
}

void reactor_destroy(void *args)
{
    reactor_event *reactor = (reactor_event *)args;

    user_data_block *cur = NULL;

    while (reactor->data_block)
    {
        cur = reactor->data_block;
        reactor->data_block = cur->next;

        if (cur)
        {
            if (cur->data)
            {
                free(cur->data);
                cur->data = NULL;
            }
            free(cur);
            cur = NULL;
        }
    }

    close(reactor->listen_fd);
    close(reactor->epoll_fd);
}

int main(int argc, char *argv[])
{
    if (argc < 2)
    {
        printf("usage: %s port\n", argv[0]);
        return -1;
    }

    reactor_event *reactor = reactor_create();

    reactor_create_server(atoi(argv[1]), reactor);

    reactor_loop(reactor);

    reactor_destroy(reactor);

    return 0;
}
