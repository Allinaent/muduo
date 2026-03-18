#include "muduo/base/Logging.h"
#include "muduo/base/Mutex.h"
#include "muduo/net/EventLoop.h"
#include "muduo/net/TcpServer.h"
#include "muduo/net/InetAddress.h"

#include <set>
#include <string>
#include <stdio.h>

using namespace muduo;
using namespace muduo::net;

class ChatServer : noncopyable
{
 public:
  ChatServer(EventLoop* loop, const InetAddress& listenAddr)
    : server_(loop, listenAddr, "ChatServer"),
      mutex_(),
      connections_(),
      nextUserId_(1)
  {
    server_.setConnectionCallback(
        std::bind(&ChatServer::onConnection, this, _1));
    server_.setMessageCallback(
        std::bind(&ChatServer::onMessage, this, _1, _2, _3));
  }

  void start()
  {
    server_.start();
  }

 private:
  void onConnection(const TcpConnectionPtr& conn)
  {
    if (conn->connected())
    {
      int userId = 0;
      {
        MutexLockGuard lock(mutex_);
        userId = nextUserId_++;
        connections_.insert(conn);
      }
      LOG_INFO << "新用户上线，当前在线人数：" << connections_.size();
    }
    else
    {
      {
        MutexLockGuard lock(mutex_);
        connections_.erase(conn);
      }
      LOG_INFO << "用户下线，当前在线人数：" << connections_.size();
    }
  }

  void onMessage(const TcpConnectionPtr& conn, Buffer* buf, Timestamp time)
  {
    while (buf->findEOL())
    {
      const char* eol = buf->findEOL();
      std::string message(buf->peek(), eol);
      buf->retrieveUntil(eol + 1);
      
      if (!message.empty())
      {
        std::string broadcastMsg = "用户" + std::to_string(getUserId(conn)) 
                                 + "说：" + message + "\n";
        
        MutexLockGuard lock(mutex_);
        for (const auto& client : connections_)
        {
          if (client != conn)
          {
            client->send(broadcastMsg);
          }
        }
      }
    }
  }

  int getUserId(const TcpConnectionPtr& conn)
  {
    return reinterpret_cast<intptr_t>(conn.get()) % 10000;
  }

  TcpServer server_;
  MutexLock mutex_;
  std::set<TcpConnectionPtr> connections_ GUARDED_BY(mutex_);
  int nextUserId_ GUARDED_BY(mutex_);
};

int main()
{
  LOG_INFO << "pid = " << getpid();
  EventLoop loop;
  InetAddress listenAddr(8888);
  ChatServer server(&loop, listenAddr);
  server.start();
  LOG_INFO << "ChatServer started on port 8888";
  loop.loop();
}
