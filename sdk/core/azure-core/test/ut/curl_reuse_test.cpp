// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

#include <azure/core/platform.hpp>

#if defined(AZ_PLATFORM_POSIX)

#include "curl_session_test.hpp"

#include <azure/core/http/curl_transport.hpp>

#include <chrono>
#include <future>
#include <list>
#include <mutex>
#include <poll.h>
#include <stdexcept>
#include <string>
#include <unistd.h>
#include <vector>

#include <netinet/in.h>
#include <sys/socket.h>

namespace Azure { namespace Core { namespace Test { namespace {
  using namespace Azure::Core::Http;
  using Http::_detail::CurlConnectionPool;
  using namespace std::chrono_literals;

  // Drive the peer from the test thread. The accepted socket itself identifies the connection.
  class CurlReuse : public testing::Test {
  private:
    int m_listener = -1;
    std::vector<int> m_peers;
    std::string m_endpoint;

    static void WaitForRead(int fd)
    {
      pollfd event{fd, POLLIN, 0};
      if (poll(&event, 1, 3000) != 1)
      {
        throw std::runtime_error("Expected activity on loopback socket " + std::to_string(fd));
      }
    }

    void SetUp() override
    {
      m_listener = socket(AF_INET, SOCK_STREAM, 0);
      ASSERT_GE(m_listener, 0);
      sockaddr_in address{};
      address.sin_family = AF_INET;
      address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
      socklen_t size = sizeof(address);
      ASSERT_EQ(bind(m_listener, reinterpret_cast<sockaddr*>(&address), size), 0);
      ASSERT_EQ(listen(m_listener, 4), 0);
      ASSERT_EQ(getsockname(m_listener, reinterpret_cast<sockaddr*>(&address), &size), 0);
      m_endpoint = "http://127.0.0.1:" + std::to_string(ntohs(address.sin_port));
      m_request = std::make_unique<Request>(HttpMethod::Get, Url(m_endpoint));
      Options.Proxy = std::string{};
      Options.ConnectionTimeout = 2s;
    }

    void TearDown() override
    {
      // Remove only this fixture's idle connections.
      auto& pool = CurlConnectionPool::g_curlConnectionPool;
      auto const prefix = m_endpoint + ",";
      std::list<std::unique_ptr<CurlNetworkConnection>> removed;
      {
        std::lock_guard<std::mutex> lock(pool.ConnectionPoolMutex);
        for (auto it = pool.ConnectionPoolIndex.begin(); it != pool.ConnectionPoolIndex.end();)
        {
          if (it->first.compare(0, prefix.size(), prefix) == 0)
          {
            removed.splice(removed.end(), it->second);
            it = pool.ConnectionPoolIndex.erase(it);
          }
          else
          {
            ++it;
          }
        }
      }
      for (int fd : m_peers)
      {
        close(fd);
      }
      if (m_listener >= 0)
      {
        close(m_listener);
      }
    }

  protected:
    std::unique_ptr<Request> m_request;
    CurlTransportOptions Options;
    Context const Deadline{std::chrono::system_clock::now() + 10s};

    std::future<std::unique_ptr<RawResponse>> Start(CurlTransport& transport, bool discard = false)
    {
      return std::async(std::launch::async, [this, &transport, discard] {
        return discard ? transport.SendAndDiscardConnection(*m_request, Deadline)
                       : transport.Send(*m_request, Deadline);
      });
    }

    int Accept()
    {
      WaitForRead(m_listener);
      int const fd = accept(m_listener, nullptr, nullptr);
      if (fd < 0)
      {
        throw std::runtime_error("Failed to accept loopback connection");
      }
      m_peers.push_back(fd);
      return fd;
    }

    static void ReadRequest(int fd)
    {
      std::string request;
      while (request.find("\r\n\r\n") == std::string::npos)
      {
        WaitForRead(fd);
        char buffer[512];
        auto const n = recv(fd, buffer, sizeof(buffer), 0);
        ASSERT_GT(n, 0);
        request.append(buffer, static_cast<size_t>(n));
      }
      EXPECT_EQ(request.find("GET "), 0u);
    }

    static void Write(int fd, std::string const& bytes)
    {
      size_t offset = 0;
      while (offset < bytes.size())
      {
        auto const n = send(fd, bytes.data() + offset, bytes.size() - offset, MSG_NOSIGNAL);
        ASSERT_GT(n, 0);
        offset += static_cast<size_t>(n);
      }
    }

    static void Reply(int fd, std::string const& headers = "Content-Length: 0")
    {
      ReadRequest(fd);
      Write(fd, "HTTP/1.1 200 OK\r\n" + headers + "\r\n\r\n");
    }

    static void ExpectClosed(int fd)
    {
      WaitForRead(fd);
      char byte;
      EXPECT_EQ(recv(fd, &byte, 1, 0), 0);
    }

    // Return the second socket first so idle order differs from creation order.
    std::pair<int, int> Seed(CurlTransport& transport)
    {
      auto first = Start(transport);
      int const a = Accept();
      Reply(a);
      auto firstResponse = first.get();
      auto second = Start(transport);
      int const b = Accept();
      Reply(b);
      auto secondResponse = second.get();
      secondResponse.reset();
      firstResponse.reset();
      return {b, a};
    }
  };

  TEST_F(CurlReuse, OrderIsByReturnTimeAndSharedAcrossTransports)
  {
    CurlTransport lifo(Options);
    CurlTransport fifo(Options, CurlConnectionReuseOrder::Fifo);
    auto peers = Seed(lifo);

    auto newest = Start(lifo);
    Reply(peers.second);
    newest.get().reset();

    auto oldest = Start(fifo);
    Reply(peers.first);
    oldest.get().reset();

    auto next = Start(fifo);
    Reply(peers.second);
    next.get().reset();
  }

  TEST_F(CurlReuse, FifoRespectsConnectionSettingsAndDisabledKeepAlive)
  {
    CurlTransport original(Options);
    auto peers = Seed(original);

    auto different = Options;
    different.NoSignal = true;
    CurlTransport separate(different, CurlConnectionReuseOrder::Fifo);
    auto fresh = Start(separate);
    int const third = Accept();
    Reply(third);
    fresh.get().reset();

    Options.HttpKeepAlive = false;
    CurlTransport noReuse(Options, CurlConnectionReuseOrder::Fifo);
    auto pending = Start(noReuse);
    Reply(peers.first);
    pending.get().reset();
    ExpectClosed(peers.first);
  }

  TEST_F(CurlReuse, DiscardFollowsTheStreamAndLeavesTheOtherConnectionAlone)
  {
    CurlTransport transport(Options, CurlConnectionReuseOrder::Fifo);
    auto peers = Seed(transport);
    auto pending = Start(transport, /*discard=*/true);
    Reply(peers.first, "Content-Length: 3");
    auto response = pending.get();
    ASSERT_EQ(response->GetStatusCode(), HttpStatusCode::Ok);
    auto stream = response->ExtractBodyStream();
    response.reset();

    // The peer hasn't sent a single body byte yet. Another send can use the other socket.
    auto other = Start(transport);
    Reply(peers.second);
    other.get().reset();

    Write(peers.first, "abc");
    EXPECT_EQ(stream->ReadToEnd(Deadline), (std::vector<uint8_t>{'a', 'b', 'c'}));
    uint8_t byte{};
    EXPECT_EQ(stream->Read(&byte, 1, Deadline), 0u);
    stream.reset();
    ExpectClosed(peers.first);

    auto again = Start(transport);
    Reply(peers.second);
    again.get().reset();
  }

  TEST_F(CurlReuse, DiscardAppliesToReplacementWhenPeerClosesBeforeHeaders)
  {
    CurlTransport transport(Options);
    auto peers = Seed(transport);
    auto pending = Start(transport, /*discard=*/true);
    ReadRequest(peers.second);
    ASSERT_EQ(shutdown(peers.second, SHUT_WR), 0);
    Reply(peers.first);
    EXPECT_EQ(pending.get()->GetStatusCode(), HttpStatusCode::Ok);
    ExpectClosed(peers.first);
  }

  TEST_F(CurlReuse, ChunkedResponseCanBeReadUntilEof)
  {
    CurlTransport transport(Options);
    auto pending = Start(transport, /*discard=*/true);
    int const fd = Accept();
    ReadRequest(fd);
    // The transport reads the first chunk size before returning the response.
    Write(fd, "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n1\r\na\r\n");
    auto stream = pending.get()->ExtractBodyStream();
    Write(fd, "2\r\nbc\r\n0\r\n\r\n");
    EXPECT_EQ(stream->ReadToEnd(Deadline), (std::vector<uint8_t>{'a', 'b', 'c'}));
    stream.reset();
    ExpectClosed(fd);
  }

  TEST_F(CurlReuse, FifoSkipsExpiredConnections)
  {
    auto& pool = CurlConnectionPool::g_curlConnectionPool;
    auto live = pool.ExtractOrCreateCurlConnection(*m_request, Options);
    int const fd = Accept();

    // An expired entry in front of the live candidate in FIFO order.
    auto expired = std::make_unique<MockCurlNetworkConnection>();
    EXPECT_CALL(*expired, GetConnectionKey())
        .WillOnce(testing::ReturnRefOfCopy(live->GetConnectionKey()));
    EXPECT_CALL(*expired, UpdateLastUsageTime());
    EXPECT_CALL(*expired, IsExpired()).WillRepeatedly(testing::Return(true));
    EXPECT_CALL(*expired, DestructObj());
    pool.MoveConnectionBackToPool(std::move(expired), true);
    pool.MoveConnectionBackToPool(std::move(live), true);

    CurlTransport transport(Options, CurlConnectionReuseOrder::Fifo);
    auto pending = Start(transport);
    Reply(fd);
    EXPECT_EQ(pending.get()->GetStatusCode(), HttpStatusCode::Ok);
  }

  TEST_F(CurlReuse, TruncationStillFailsAndAnAbandonedStreamIsNotPooled)
  {
    CurlTransport transport(Options);
    auto peers = Seed(transport);
    auto pending = Start(transport, /*discard=*/true);
    Reply(peers.second, "Content-Length: 4");
    auto stream = pending.get()->ExtractBodyStream();
    ASSERT_EQ(shutdown(peers.second, SHUT_WR), 0);
    EXPECT_THROW(stream->ReadToEnd(Deadline), TransportException);
    stream.reset();
    ExpectClosed(peers.second);

    auto abandoned = Start(transport);
    Reply(peers.first, "Content-Length: 1");
    abandoned.get().reset();
    ExpectClosed(peers.first);
  }
}}}} // namespace Azure::Core::Test

#endif
