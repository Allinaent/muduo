// 聊天室服务器 - 使用muduo网络库实现
// 功能：支持多客户端连接，消息广播给所有在线客户端

#include "muduo/base/Logging.h"
#include "muduo/base/Mutex.h"
#include "muduo/net/EventLoop.h"
#include "muduo/net/TcpServer.h"
#include "muduo/net/TcpConnection.h"
#include "muduo/net/Buffer.h"

#include <set>
#include <map>
#include <string>
#include <unistd.h>

using namespace muduo;
using namespace muduo::net;

class ChatServer : noncopyable
{
 public:
  ChatServer(EventLoop* loop, const InetAddress& listenAddr)
    : server_(loop, listenAddr, "ChatServer"),
      nextUserId_(1)
  {
    server_.setConnectionCallback(
        std::bind(&ChatServer::onConnection, this, std::placeholders::_1));
    server_.setMessageCallback(
        std::bind(&ChatServer::onMessage, this, std::placeholders::_1, std::placeholders::_2, std::placeholders::_3));
  }

  void start()
  {
    server_.start();
  }

 private:
  // 连接回调函数 - 处理新连接和断开连接
  void onConnection(const TcpConnectionPtr& conn)
  {
    if (conn->connected())
    {
      // 新用户上线
      int userId;
      {
        MutexLockGuard lock(mutex_);
        userId = nextUserId_++;
        userIdMap_[conn] = userId;
        connections_.insert(conn);
        LOG_INFO << "新用户上线，当前在线人数：" << connections_.size();
      }
      
      // 给新用户发送欢迎消息
      string welcomeMsg = "欢迎来到聊天室！你的用户ID是：用户" + std::to_string(userId) + "\n";
      conn->send(welcomeMsg);
      
      // 广播系统消息通知其他用户
      string joinMsg = "[系统] 用户" + std::to_string(userId) + " 加入了聊天室\n";
      broadcastMessage(joinMsg, conn);
    }
    else
    {
      // 用户下线
      int userId = 0;
      {
        MutexLockGuard lock(mutex_);
        auto it = userIdMap_.find(conn);
        if (it != userIdMap_.end())
        {
          userId = it->second;
          userIdMap_.erase(it);
        }
        connections_.erase(conn);
        LOG_INFO << "用户下线，当前在线人数：" << connections_.size();
      }
      
      // 广播系统消息通知其他用户
      if (userId > 0)
      {
        string leaveMsg = "[系统] 用户" + std::to_string(userId) + " 离开了聊天室\n";
        broadcastMessage(leaveMsg, conn);
      }
    }
  }

  // 消息回调函数 - 处理收到的消息
  void onMessage(const TcpConnectionPtr& conn, Buffer* buf, Timestamp time)
  {
    // 按行读取消息（处理粘包问题，以\n作为消息分隔符）
    while (buf->readableBytes() > 0)
    {
      // 查找换行符
      const char* crlf = buf->findCRLF();
      if (crlf)
      {
        string msg(buf->peek(), crlf);
        buf->retrieveUntil(crlf + 2);  // 跳过 \r\n
        
        if (!msg.empty())
        {
          int userId = 0;
          {
            MutexLockGuard lock(mutex_);
            auto it = userIdMap_.find(conn);
            if (it != userIdMap_.end())
            {
              userId = it->second;
            }
          }
          
          if (userId > 0)
          {
            LOG_INFO << "收到用户" << userId << "的消息: " << msg;
            
            // 构造广播消息格式：[用户名]说：消息内容
            string broadcastMsg = "[用户" + std::to_string(userId) + "]说：" + msg + "\n";
            
            // 广播给所有其他客户端
            broadcastMessage(broadcastMsg, conn);
          }
        }
      }
      else
      {
        // 没有找到完整的行，等待更多数据
        break;
      }
    }
  }

  // 广播消息给所有客户端（除了发送者）
  void broadcastMessage(const string& message, const TcpConnectionPtr& sender)
  {
    MutexLockGuard lock(mutex_);
    for (const auto& conn : connections_)
    {
      // 排除发送者自己
      if (conn != sender)
      {
        conn->send(message);
      }
    }
  }

  typedef std::set<TcpConnectionPtr> ConnectionList;
  typedef std::map<TcpConnectionPtr, int> UserIdMap;
  
  TcpServer server_;
  ConnectionList connections_ GUARDED_BY(mutex_);
  UserIdMap userIdMap_ GUARDED_BY(mutex_);
  int nextUserId_ GUARDED_BY(mutex_);
  mutable MutexLock mutex_;
};

int main(int argc, char* argv[])
{
  LOG_INFO << "pid = " << getpid();
  
  // 创建EventLoop（单线程模式）
  EventLoop loop;
  
  // 监听8888端口
  InetAddress listenAddr(8888);
  
  ChatServer server(&loop, listenAddr);
  
  LOG_INFO << "聊天室服务器启动，监听端口：8888";
  server.start();
  
  // 启动事件循环
  loop.loop();
  
  return 0;
}
