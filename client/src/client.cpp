#include <quickfix/Application.h>
#include <quickfix/MessageCracker.h>
#include <quickfix/SocketInitiator.h>
#include <quickfix/SessionSettings.h>
#include <quickfix/MessageStore.h>
#ifdef DEBUG
#include <quickfix/FileLog.h>
#endif
#include <quickfix/fix44/NewOrderSingle.h>
#include <quickfix/fix44/OrderCancelRequest.h>
#include <quickfix/fix44/OrderCancelReject.h>
#include <quickfix/fix44/ExecutionReport.h>
#include <iostream>
#include <thread>
#include <chrono>
#include <vector>
#include <unordered_map>
#include <condition_variable>
#include <random>
#include <sstream>
#include <atomic>
#include <sys/socket.h>
#include <netinet/in.h>
#include <unistd.h>

const double CANCEL_RATIO = 0.3;

enum class Mode
{
  BENCHMARK,
  SERVICE
};

struct Action
{
  enum Type
  {
    NEW,
    CANCEL_VALID,
    CANCEL_INVALID
  } type;
  int index;
};

class FixClient : public FIX::Application, public FIX::MessageCracker
{
public:
  int maxMsg = 100000;
  FIX::SessionID sessionID;
  std::atomic<bool> loggedOn{false};
  std::atomic<bool> finished{false};
  Mode mode = Mode::BENCHMARK;
  std::vector<long long> latencies;
  std::chrono::high_resolution_clock::time_point t1;
  std::atomic<bool> waitingResponse{false};
  int count = 0;
  std::vector<Action> actions;
  std::vector<FIX44::NewOrderSingle> newOrders;
  std::vector<FIX44::OrderCancelRequest> cancels;
  std::mutex respMutex;
  std::condition_variable respCv;
  std::unordered_map<std::string, std::string> responses;

  /// Notification of a session begin created
  void onCreate(const FIX::SessionID &id) override
  {
    sessionID = id;
  }
  /// Notification of a session successfully logging on
  void onLogon(const FIX::SessionID &id) override
  {
    std::cout << "[CLIENT] " << id.getSenderCompID().getValue()
              << " Logon successful on " << id.getTargetCompID().getValue() << std::endl;
    sessionID = id;
    loggedOn = true;
  }
  /// Notification of a session logging off or disconnecting
  void onLogout(const FIX::SessionID &id) override
  {
    std::cout << "[CLIENT] " << id.getSenderCompID().getValue()
              << " Logout from " << id.getTargetCompID().getValue() << std::endl;
  }
  /// Notification of admin message being sent to target
  void toAdmin(FIX::Message &, const FIX::SessionID &) override {}
  /// Notification of admin message being received from target
  void fromAdmin(const FIX::Message &, const FIX::SessionID &) throw(FIX::FieldNotFound, FIX::IncorrectDataFormat,
                                                                     FIX::IncorrectTagValue, FIX::RejectLogon) override {}
  /// Notification of app message being sent to target
  void toApp(FIX::Message &, const FIX::SessionID &) throw(FIX::DoNotSend) override {}

  void onMessage(const FIX44::ExecutionReport &msg, const FIX::SessionID &)
  {
#ifdef DEBUG
    std::cout << "[CLIENT] recv executionReport" << std::endl;
#endif
    if (waitingResponse)
    {
      auto t2 = std::chrono::high_resolution_clock::now();

      long long latency =
          std::chrono::duration_cast<std::chrono::nanoseconds>(t2 - t1).count();

      latencies.push_back(latency);

      waitingResponse = false;
      count++;

      if (count < maxMsg)
        sendNext();
      else
        printStats();
    }

    FIX::ClOrdID clOrdId;
    msg.get(clOrdId);

    std::string id = clOrdId.getValue();

    {
      std::lock_guard<std::mutex> lock(respMutex);
      responses[id] = msg.toString();
    }

    respCv.notify_all();
  }

  /// Notification of app message being received from target
  void fromApp(const FIX::Message &msg, const FIX::SessionID &id) throw(FIX::FieldNotFound, FIX::IncorrectDataFormat,
                                                                        FIX::IncorrectTagValue, FIX::UnsupportedMessageType) override
  {
#ifdef DEBUG
    std::cout << "[CLIENT] raw: " << msg << std::endl;
#endif
    bool handled = false;
    try
    {
      crack(msg, id);
      handled = true;
    }
    catch (...)
    {
    }

    if (!handled && waitingResponse)
    {
      auto t2 = std::chrono::high_resolution_clock::now();

      long long latency =
          std::chrono::duration_cast<std::chrono::nanoseconds>(t2 - t1).count();

      latencies.resize(maxMsg);
      latencies[count++] = latency;

      waitingResponse = false;

      if (count < maxMsg)
        sendNext();
      else
        printStats();
    }
  }

  void onMessage(const FIX::Message &msg, const FIX::SessionID &)
  {
#ifdef DEBUG
    std::cout << "[CLIENT] recv generic msg: " << msg << std::endl;
#endif

    if (waitingResponse)
    {
      auto t2 = std::chrono::high_resolution_clock::now();

      long long latency =
          std::chrono::duration_cast<std::chrono::nanoseconds>(t2 - t1).count();

      latencies.push_back(latency);

      waitingResponse = false;
      count++;

      if (count < maxMsg)
        sendNext();
      else
        printStats();
    }
  }

  void onMessage(const FIX44::OrderCancelReject &msg, const FIX::SessionID &)
  {
#ifdef DEBUG
    std::cout << "[CLIENT] recv cancel reject" << std::endl;
#endif

    if (waitingResponse)
    {
      auto t2 = std::chrono::high_resolution_clock::now();

      long long latency =
          std::chrono::duration_cast<std::chrono::nanoseconds>(t2 - t1).count();

      latencies.push_back(latency);

      waitingResponse = false;
      count++;

      if (count < maxMsg)
        sendNext();
      else
        printStats();
    }

    FIX::ClOrdID clOrdId;
    msg.get(clOrdId);

    std::string id = clOrdId.getValue();

    {
      std::lock_guard<std::mutex> lock(respMutex);
      responses[id] = msg.toString();
    }

    respCv.notify_all();
  }
  void generateWorkload()
  {
#ifdef DEBUG
    std::cout << "[CLIENT] generate workload: " << maxMsg << std::endl;
#endif
    std::mt19937 rng(42);
    std::uniform_real_distribution<> dist(0.0, 1.0);

    int active = 0;

    for (int i = 0; i < maxMsg; ++i)
    {

      double r = dist(rng);

      if (active == 0 || r < 0.6)
      {
        // new
        actions.push_back({Action::NEW, i});
        active++;
      }
      else if (r < 0.95)
      {
        // cxl valid
        int idx = rng() % active;
        actions.push_back({Action::CANCEL_VALID, idx});
      }
      else
      {
        // cxl invalid
        int fake = maxMsg + (rng() % maxMsg);
        actions.push_back({Action::CANCEL_INVALID, fake});
      }
    }
  }

  void buildMessages()
  {
    std::mt19937 rng(42);

    std::vector<std::string> symbols = {"PETR4", "VALE3"};
    std::uniform_int_distribution<> symbolDist(0, symbols.size() - 1);
    std::uniform_int_distribution<> sideDist(0, 1);
    std::uniform_int_distribution<> qtyDist(1, 99999);
    std::uniform_int_distribution<> priceTicks(1, 99999); // 10.00 a 9999.99

    for (int i = 0; i < maxMsg; ++i)
    {
      std::string id = std::to_string(i);
      std::string symbol = symbols[symbolDist(rng)];
      FIX::Side side = sideDist(rng)
                           ? FIX::Side_BUY
                           : FIX::Side_SELL;
      int qty = qtyDist(rng);
      double price = std::round(priceTicks(rng) * 100.0) / 100.0 / 100.0;
      FIX44::NewOrderSingle order(
          FIX::ClOrdID(id),
          side,
          FIX::TransactTime(),
          FIX::OrdType(FIX::OrdType_LIMIT));

      order.set(FIX::Symbol(symbol));
      order.set(FIX::OrderQty(qty));
      order.set(FIX::Price(price));

      newOrders.push_back(order);

      FIX44::OrderCancelRequest cancel(
          FIX::OrigClOrdID(id),
          FIX::ClOrdID(id + "_C"),
          side,
          FIX::TransactTime());

      cancel.set(FIX::Symbol(symbol));
      cancels.push_back(cancel);
    }
  }

  void sendNext()
  {
    if (waitingResponse)
      return;

    waitingResponse = true;
    const Action &a = actions[count];
#ifdef DEBUG
    std::cout << "[CLIENT] send count: " << count << std::endl;
#endif

    t1 = std::chrono::high_resolution_clock::now();

    if (a.type == Action::NEW)
      FIX::Session::sendToTarget(newOrders[a.index], sessionID);
    else if (a.type == Action::CANCEL_VALID)
      FIX::Session::sendToTarget(cancels[a.index], sessionID);
    else
    {
      std::string fakeId = std::to_string(a.index);

      FIX44::OrderCancelRequest cancel(
          FIX::OrigClOrdID(fakeId),
          FIX::ClOrdID(fakeId + "_C"),
          FIX::Side(FIX::Side_BUY),
          FIX::TransactTime());

      cancel.set(FIX::Symbol("PETR4"));

      FIX::Session::sendToTarget(cancel, sessionID);
    }
  }

  void printStats()
  {
    long long sum = 0;
    for (auto l : latencies)
      sum += l;

    double avg_ns = (double)sum / latencies.size();
    double avg_ms = avg_ns / 1e6;

    std::cout << "[CLIENT] Messages: " << latencies.size() << std::endl;
    std::cout << "[CLIENT] Average latency: " << avg_ms << " ms" << std::endl;
    finished = true;
  }

  void runService()
  {
    int server_fd = socket(AF_INET, SOCK_STREAM, 0);

    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(7000);
    addr.sin_addr.s_addr = INADDR_ANY;

    bind(server_fd, (struct sockaddr *)&addr, sizeof(addr));
    listen(server_fd, 5);

    std::cout << "[CLIENT] Client listening on port 7000" << std::endl;

    while (true)
    {
      int client = accept(server_fd, nullptr, nullptr);

      char buffer[1024] = {0};
      size_t n = read(client, buffer, sizeof(buffer) - 1);

      if (n <= 0)
      {
        close(client);
        continue;
      }

      std::string input(buffer);
      std::istringstream iss(input);

      std::string cmd;
      iss >> cmd;

      if (cmd == "NEW")
      {
        std::string symbol, sideStr, clOrdId;
        int qty;
        double price;

        iss >> symbol >> sideStr >> qty >> price >> clOrdId;

        FIX::Side side = (sideStr == "BUY") ? FIX::Side_BUY : FIX::Side_SELL;

        FIX44::NewOrderSingle order(
            FIX::ClOrdID(clOrdId),
            side,
            FIX::TransactTime(),
            FIX::OrdType(FIX::OrdType_LIMIT));

        order.set(FIX::Symbol(symbol));
        order.set(FIX::OrderQty(qty));
        order.set(FIX::Price(price));

        FIX::Session::sendToTarget(order, sessionID);

        std::unique_lock<std::mutex> lock(respMutex);
        respCv.wait(lock, [&]
                    { return responses.count(clOrdId); });

        std::string resp = responses[clOrdId];
        responses.erase(clOrdId);

        send(client, resp.c_str(), resp.size(), 0);
      }

      else if (cmd == "CANCEL")
      {
        std::string origId;
        iss >> origId;

        std::string cancelId = origId + "_C";

        FIX44::OrderCancelRequest cancel(
            FIX::OrigClOrdID(origId),
            FIX::ClOrdID(cancelId),
            FIX::Side(FIX::Side_BUY),
            FIX::TransactTime());

        cancel.set(FIX::Symbol("PETR4"));

        FIX::Session::sendToTarget(cancel, sessionID);

        std::unique_lock<std::mutex> lock(respMutex);
        respCv.wait(lock, [&]
                    { return responses.count(cancelId); });

        std::string resp = responses[cancelId];
        responses.erase(cancelId);

        send(client, resp.c_str(), resp.size(), 0);
      }

      close(client);
    }
  }
};

int main(int argc, char **argv)
{
  Mode mode = Mode::BENCHMARK;
  int maxMsg = 100000;
  bool keepalive = false;
  if (argc > 1)
  {
    std::string arg = argv[1];

    if (arg == "service")
      mode = Mode::SERVICE;
    else if (arg == "benchmark")
    {
      mode = Mode::BENCHMARK;

      if (argc > 2)
        maxMsg = std::stoi(argv[2]);
      if (argc > 3)
        keepalive = std::string(argv[3]) == "keepalive";
    }
  }

  try
  {
    FIX::SessionSettings settings("conf/initiator.cfg");
    FixClient app;
    // FileStoreFactory storeFactory(settings);
    FIX::MemoryStoreFactory storeFactory;
#ifdef DEBUG
    FIX::FileLogFactory logFactory(settings);
    FIX::SocketInitiator initiator(app, storeFactory, settings, logFactory);
#else
    FIX::SocketInitiator initiator(app, storeFactory, settings);
#endif
    initiator.start();

    while (!app.loggedOn)
    {
      std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }

    if (mode == Mode::BENCHMARK)
    {
      app.maxMsg = maxMsg;
      app.count = 0;
      app.latencies.reserve(maxMsg);
      app.latencies.clear();
      app.actions.clear();
      app.newOrders.clear();
      app.cancels.clear();
      app.generateWorkload();
      app.buildMessages();
      app.sendNext();

      while (!app.finished)
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
      if (keepalive)
        while (true)
          std::this_thread::sleep_for(std::chrono::seconds(60));
    }
    else
    {
      app.runService();
    }

    initiator.stop();
  }
  catch (std::exception &e)
  {
    std::cerr << "[ERROR] " << e.what() << std::endl;
  }

  return 0;
}