#include <iostream>
#include <cstring>
#include <string>
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <unistd.h>
#include <fcntl.h>
#include <sys/epoll.h>
#include <errno.h>
#include <chrono>
#include <sstream>
#include <iomanip>

const int MAX_EVENTS = 10;
const int PORT = 8080;
const int BUFFER_SIZE = 1024;

// Функция получения текущего времени
std::string get_current_time()
{
  auto now = std::chrono::system_clock::now();
  std::time_t t = std::chrono::system_clock::to_time_t(now);
  std::stringstream ss;
  ss << std::put_time(std::localtime(&t), "%Y-%m-%d %H:%M:%S");

  return ss.str();
}

// Функция обработки команд
bool process_command(int fd, const char *buffer, int buffer_length, bool &shutdown_process,
                     int &total, int &current, struct sockaddr *client_addr = nullptr, socklen_t client_len = 0)
{
  std::string message(buffer, buffer_length);

  while (!message.empty() && (message.back() == '\n' || message.back() == '\r'))
    message.pop_back();

  if (message == "/time")
    message = get_current_time() + "\n";
  else if (message == "/stats")
  {
    message = "Total connections: " + std::to_string(total) +
              ", Current connections: " + std::to_string(current) + "\n";
  }
  else if (message == "/shutdown")
  {
    message = "Server shutting down.\n";
    std::cout << "Server shutdown by the client\n";
    shutdown_process = true;
  }
  else
    message = message + "\n";

  if (client_addr == nullptr)
  {
    if (send(fd, message.c_str(), message.length(), 0) == -1)
      perror("send TCP");
  }
  else if (sendto(fd, message.c_str(), message.length(), 0, client_addr, client_len) == -1)
    perror("sendto UDP");

  return shutdown_process;
}

// Функция для установки сокета в неблокирующий режим
int set_nonblocking(int sockfd)
{
  if (fcntl(sockfd, F_SETFL, fcntl(sockfd, F_GETFL, 0) | O_NONBLOCK) == -1)
  {
    perror("fcntl");
    exit(EXIT_FAILURE);
  }

  return 0;
}

int main()
{
  int total = 0;
  int current = 0;
  int tcp_sock, udp_sock, epoll_fd;
  char bufferTCP[BUFFER_SIZE];
  char bufferUDP[BUFFER_SIZE];
  char ip_str[INET_ADDRSTRLEN];
  bool shutdown_process = false;

  struct sockaddr_in connTCP_addr, clientUDP_addr, clientTCP_addr;
  socklen_t connTCP_len = sizeof(connTCP_addr);
  socklen_t clientUDP_len = sizeof(clientUDP_addr);
  socklen_t clientTCP_len = sizeof(clientTCP_addr);

  struct sockaddr_in server_addr;
  memset(&server_addr, 0, sizeof(server_addr));
  server_addr.sin_family = AF_INET;
  server_addr.sin_addr.s_addr = INADDR_ANY;
  server_addr.sin_port = htons(PORT);

  struct epoll_event event, events[MAX_EVENTS];
  event.events = EPOLLIN | EPOLLET;

  // Создание TCP сокета
  if ((tcp_sock = socket(AF_INET, SOCK_STREAM, 0)) == -1)
  {
    perror("socket TCP");
    exit(EXIT_FAILURE);
  }
  set_nonblocking(tcp_sock);

  if (bind(tcp_sock, (struct sockaddr *)&server_addr, sizeof(server_addr)) == -1)
  {
    perror("bind TCP");
    exit(EXIT_FAILURE);
  }

  if (listen(tcp_sock, 5) == -1)
  {
    perror("listen TCP");
    exit(EXIT_FAILURE);
  }

  // Создание UDP сокета
  if ((udp_sock = socket(AF_INET, SOCK_DGRAM, 0)) == -1)
  {
    perror("socket UDP");
    exit(EXIT_FAILURE);
  }
  set_nonblocking(udp_sock);

  if (bind(udp_sock, (struct sockaddr *)&server_addr, sizeof(server_addr)) == -1)
  {
    perror("bind UDP");
    exit(EXIT_FAILURE);
  }
  std::cout << "Server listening on port " << PORT << " (TCP/UDP)\n";

  // Инициализация epoll
  if ((epoll_fd = epoll_create1(0)) == -1)
  {
    perror("epoll_create1");
    exit(EXIT_FAILURE);
  }
  event.data.fd = tcp_sock;

  if (epoll_ctl(epoll_fd, EPOLL_CTL_ADD, tcp_sock, &event) == -1)
  {
    perror("epoll_ctl TCP");
    exit(EXIT_FAILURE);
  }
  event.data.fd = udp_sock;

  if (epoll_ctl(epoll_fd, EPOLL_CTL_ADD, udp_sock, &event) == -1)
  {
    perror("epoll_ctl UDP");
    exit(EXIT_FAILURE);
  }

  // Цикл обработки событий epoll
  while (!shutdown_process)
  {
    int nfds = epoll_wait(epoll_fd, events, MAX_EVENTS, -1);

    if (nfds == -1)
    {
      perror("epoll_wait");
      exit(EXIT_FAILURE);
    }

    for (int n = 0; n < nfds; ++n)
    {
      if (shutdown_process)
        break;

      // Обработка нового TCP соединения
      if (events[n].data.fd == tcp_sock)
      {
        while (true)
        {
          int conn_sock = accept(tcp_sock, (struct sockaddr *)&connTCP_addr, &connTCP_len);

          if (conn_sock == -1)
            if (errno == EAGAIN || errno == EWOULDBLOCK)
              break;
            else
            {
              perror("accept");
              break;
            }
          set_nonblocking(conn_sock);
          event.data.fd = conn_sock;

          if (epoll_ctl(epoll_fd, EPOLL_CTL_ADD, conn_sock, &event) == -1)
          {
            perror("epoll_ctl new TCP client");
            close(conn_sock);
            break;
          }
          inet_ntop(AF_INET, &(connTCP_addr.sin_addr), ip_str, INET_ADDRSTRLEN);
          std::cout << "New TCP connection " << ip_str << "\n";
          total++;
          current++;
        }
      }
      // Обработка UDP данных
      else if (events[n].data.fd == udp_sock)
      {
        while (true)
        {
          int bytes_read = recvfrom(udp_sock, bufferUDP, BUFFER_SIZE, 0, (struct sockaddr *)&clientUDP_addr, &clientUDP_len);

          if (bytes_read == -1)
            if (errno == EAGAIN || errno == EWOULDBLOCK)
              break;
            else
            {
              perror("recvfrom");
              break;
            }
          inet_ntop(AF_INET, &(clientUDP_addr.sin_addr), ip_str, INET_ADDRSTRLEN);
          std::cout << "Received UDP data " << ip_str << "\n";

          if (process_command(udp_sock, bufferUDP, bytes_read, shutdown_process, total, current, (struct sockaddr *)&clientUDP_addr, clientUDP_len))
            break;
        }
      }
      else
      {
        // Обработка данных TCP
        if (getpeername(events[n].data.fd, (struct sockaddr *)&clientTCP_addr, &clientTCP_len) == -1)
        {
          perror("getpeername");
          close(events[n].data.fd);
          break;
        }
        inet_ntop(AF_INET, &(clientTCP_addr.sin_addr), ip_str, INET_ADDRSTRLEN);

        while (true)
        {
          int bytes_read = recv(events[n].data.fd, bufferTCP, BUFFER_SIZE, 0);

          if (bytes_read == -1)
            if (errno == EAGAIN || errno == EWOULDBLOCK)
              break;
            else
            {
              perror("recv");
              close(events[n].data.fd);
              break;
            }
          else if (bytes_read == 0)
          {
            close(events[n].data.fd);
            std::cout << "Client disconnected " << ip_str << "\n";
            current--;
            break;
          }
          std::cout << "Received TCP data " << ip_str << "\n";

          if (process_command(events[n].data.fd, bufferTCP, bytes_read, shutdown_process, total, current))
            break;
        }
      }
    }
  }
  close(epoll_fd);
  close(tcp_sock);
  close(udp_sock);

  return 0;
}