// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

#if defined(__linux__) && defined(BUILD_CURL_HTTP_TRANSPORT_ADAPTER)

#include "curl_session_test.hpp"

#include <azure/core/http/curl_transport.hpp>

#include <atomic>
#include <poll.h>
#include <stdexcept>
#include <thread>
#include <unistd.h>
#include <vector>

#include <gtest/gtest.h>
#include <http/curl/curl_connection_pool_private.hpp>
#include <netinet/in.h>
#include <sys/socket.h>

namespace Azure { namespace Core { namespace Test {
  namespace {
    using namespace Azure::Core::Http;
    using Http::_detail::CurlConnectionPool;

    constexpr size_t BodySize = 16 * 1024;

    // Each accepted TCP connection gets an ID returned with every response on that socket.
    class KeepAliveServer final {
    private:
      int m_listener = -1;
      uint16_t m_port = 0;
      std::atomic<bool> m_stop{false};
      std::thread m_thread;

      void Serve()
      {
        std::vector<pollfd> sockets{{m_listener, POLLIN, 0}};
        std::vector<std::string> requests(1);

        while (!m_stop)
        {
          if (poll(sockets.data(), sockets.size(), 20) <= 0)
          {
            continue;
          }

          for (size_t i = 1; i < sockets.size(); ++i)
          {
            if (sockets[i].revents == 0)
            {
              continue;
            }
            char buffer[1024];
            auto size = recv(sockets[i].fd, buffer, sizeof(buffer), 0);
            if (size <= 0)
            {
              close(sockets[i].fd);
              sockets[i].fd = -1;
              continue;
            }
            requests[i].append(buffer, static_cast<size_t>(size));
            if (requests[i].find("\r\n\r\n") == std::string::npos)
            {
              continue;
            }
            bool const empty = requests[i].find("/empty HTTP/1.1\r\n") != std::string::npos;
            bool const truncated = requests[i].find("/truncated HTTP/1.1\r\n") != std::string::npos;
            requests[i].clear();

            auto const response = "HTTP/1.1 200 OK\r\nContent-Length: "
                + std::to_string(empty ? 0 : BodySize) + "\r\nX-Connection-Id: " + std::to_string(i)
                + "\r\n\r\n" + std::string(empty ? 0 : (truncated ? 1 : BodySize), 'x');
            size_t offset = 0;
            while (offset < response.size())
            {
              auto sent = send(
                  sockets[i].fd, response.data() + offset, response.size() - offset, MSG_NOSIGNAL);
              if (sent <= 0)
              {
                close(sockets[i].fd);
                sockets[i].fd = -1;
                break;
              }
              offset += static_cast<size_t>(sent);
            }
            if (truncated && sockets[i].fd >= 0)
            {
              close(sockets[i].fd);
              sockets[i].fd = -1;
            }
          }

          if (sockets.front().revents & POLLIN)
          {
            auto fd = accept(m_listener, nullptr, nullptr);
            if (fd >= 0)
            {
              sockets.push_back({fd, POLLIN, 0});
              requests.emplace_back();
            }
          }
        }
        for (size_t i = 1; i < sockets.size(); ++i)
        {
          if (sockets[i].fd >= 0)
          {
            close(sockets[i].fd);
          }
        }
      }

    public:
      KeepAliveServer()
      {
        sockaddr_in address{};
        address.sin_family = AF_INET;
        address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
        socklen_t size = sizeof(address);
        m_listener = socket(AF_INET, SOCK_STREAM, 0);
        if (m_listener < 0)
        {
          throw std::runtime_error("Failed to create loopback server socket.");
        }
        try
        {
          if (bind(m_listener, reinterpret_cast<sockaddr*>(&address), size) != 0
              || getsockname(m_listener, reinterpret_cast<sockaddr*>(&address), &size) != 0
              || listen(m_listener, 4) != 0)
          {
            throw std::runtime_error("Failed to start loopback server.");
          }
          m_port = ntohs(address.sin_port);
          m_thread = std::thread([this] { Serve(); });
        }
        catch (...)
        {
          close(m_listener);
          throw;
        }
      }

      ~KeepAliveServer()
      {
        m_stop = true;
        m_thread.join();
        close(m_listener);
      }

      std::string Endpoint() const { return "http://127.0.0.1:" + std::to_string(m_port); }
    };

    class CurlConnectionReuse : public testing::Test {
    private:
      KeepAliveServer m_server;

    protected:
      Request MakeRequest(std::string const& path = "/")
      {
        return Request(HttpMethod::Get, Url(m_server.Endpoint() + path));
      }

      static CurlTransportOptions Options()
      {
        CurlTransportOptions options;
        options.Proxy = std::string{};
        options.ConnectionTimeout = std::chrono::seconds(2);
        return options;
      }

      static Context Deadline()
      {
        return Context(std::chrono::system_clock::now() + std::chrono::seconds(5));
      }

      static std::string ConnectionId(RawResponse const& response)
      {
        EXPECT_EQ(response.GetStatusCode(), HttpStatusCode::Ok);
        return response.GetHeaders().at("x-connection-id");
      }

      static std::string Drain(std::unique_ptr<RawResponse> response, Context const& context)
      {
        auto stream = response->ExtractBodyStream();
        auto body = stream->ReadToEnd(context);
        EXPECT_EQ(body, std::vector<uint8_t>(BodySize, 'x'));
        uint8_t byte{};
        EXPECT_EQ(stream->Read(&byte, 1, context), 0u);
        return ConnectionId(*response);
      }

      void TearDown() override
      {
        auto& pool = CurlConnectionPool::g_curlConnectionPool;
        auto const keyPrefix = m_server.Endpoint() + ",";
        std::lock_guard<std::mutex> lock(pool.ConnectionPoolMutex);
        for (auto it = pool.ConnectionPoolIndex.begin(); it != pool.ConnectionPoolIndex.end();)
        {
          if (it->first.find(keyPrefix) == 0)
          {
            it = pool.ConnectionPoolIndex.erase(it);
          }
          else
          {
            ++it;
          }
        }
      }
    };
  } // namespace

  TEST_F(CurlConnectionReuse, DefaultLifoAndOptInFifoShareIdleConnections)
  {
    auto options = Options();
    CurlTransport lifo(options);
    options.EnableFifoConnectionReuse = true;
    CurlTransport fifo(options);
    auto context = Deadline();
    auto requestA = MakeRequest();
    auto requestB = MakeRequest();
    auto responseA = lifo.Send(requestA, context);
    auto responseB = lifo.Send(requestB, context);
    auto first = Drain(std::move(responseA), context);
    auto second = Drain(std::move(responseB), context);
    ASSERT_NE(first, second);

    EXPECT_EQ(Drain(lifo.Send(requestA, context), context), second);
    EXPECT_EQ(Drain(fifo.Send(requestA, context), context), first);
    EXPECT_EQ(Drain(fifo.Send(requestA, context), context), second);
    EXPECT_EQ(Drain(lifo.Send(requestA, context), context), second);
  }

  TEST_F(CurlConnectionReuse, FifoSkipsExpiredIdleConnection)
  {
    auto options = Options();
    options.EnableFifoConnectionReuse = true;
    CurlTransport transport(options);
    auto context = Deadline();
    auto request = MakeRequest();
    auto response = transport.Send(request, context);

    // Seed an expired entry without waiting for the real idle timeout.
    auto& pool = CurlConnectionPool::g_curlConnectionPool;
    auto spare = pool.ExtractOrCreateCurlConnection(request, options);
    auto expired = std::make_unique<MockCurlNetworkConnection>();
    std::string const key = spare->GetConnectionKey();
    EXPECT_CALL(*expired, GetConnectionKey()).WillOnce(testing::ReturnRefOfCopy(key));
    EXPECT_CALL(*expired, UpdateLastUsageTime());
    EXPECT_CALL(*expired, IsExpired()).WillRepeatedly(testing::Return(true));
    EXPECT_CALL(*expired, DestructObj());
    pool.MoveConnectionBackToPool(std::move(expired), true);

    auto first = Drain(std::move(response), context);
    EXPECT_EQ(Drain(transport.Send(request, context), context), first);
  }

  TEST_F(CurlConnectionReuse, DiscardStreamsToEofAndLeavesOtherConnectionReusable)
  {
    CurlTransport transport(Options());
    auto context = Deadline();
    auto requestA = MakeRequest();
    auto requestB = MakeRequest();
    auto responseA = transport.Send(requestA, context);
    auto responseB = transport.Send(requestB, context);
    auto first = Drain(std::move(responseA), context);
    auto second = Drain(std::move(responseB), context);
    ASSERT_NE(first, second);

    auto discard = context.WithValue(CurlTransport::DiscardConnection, true);
    EXPECT_EQ(Drain(transport.Send(requestB, discard), context), second);

    auto response = transport.Send(requestA, context);
    EXPECT_EQ(ConnectionId(*response), first);
    // Hold the surviving connection checked out while verifying a new connection is needed.
    auto replacement = Drain(transport.Send(requestB, context), context);
    EXPECT_NE(replacement, first);
    EXPECT_NE(replacement, second);
    EXPECT_EQ(Drain(std::move(response), context), first);
    EXPECT_EQ(Drain(transport.Send(requestA, context), context), first);
  }

  TEST_F(CurlConnectionReuse, AbandonedResponseAndExplicitlyDiscardedEmptyResponseAreNotReused)
  {
    CurlTransport transport(Options());
    auto context = Deadline();
    auto request = MakeRequest();
    auto empty = MakeRequest("/empty");
    auto abandoned = ConnectionId(*transport.Send(request, context));
    auto emptyId = ConnectionId(
        *transport.Send(empty, context.WithValue(CurlTransport::DiscardConnection, true)));
    EXPECT_NE(abandoned, emptyId);

    auto reused = ConnectionId(
        *transport.Send(empty, context.WithValue(CurlTransport::DiscardConnection, false)));
    EXPECT_NE(emptyId, reused);
    EXPECT_EQ(Drain(transport.Send(request, context), context), reused);
  }

  TEST_F(CurlConnectionReuse, DiscardDoesNotHideStreamingErrors)
  {
    CurlTransport transport(Options());
    auto context = Deadline();
    auto truncated = MakeRequest("/truncated");
    auto discard = context.WithValue(CurlTransport::DiscardConnection, true);
    auto response = transport.Send(truncated, discard);
    auto failedId = ConnectionId(*response);
    auto body = response->ExtractBodyStream();
    EXPECT_THROW(body->ReadToEnd(context), TransportException);
    body.reset();

    auto request = MakeRequest();
    EXPECT_NE(Drain(transport.Send(request, context), context), failedId);
  }

}}} // namespace Azure::Core::Test

#endif
