#include <unordered_map>
#include <map>
#include <vector>
#include <atomic>
#include <iostream>
#include <thread>
#include <algorithm>
#include <list>
#include <unordered_set>
#include <sstream>
#include <cmath>
#include <quickfix/Application.h>
#include <quickfix/MessageCracker.h>
#include <quickfix/SocketAcceptor.h>
#include <quickfix/SessionSettings.h>
#include <quickfix/MessageStore.h>
#ifdef DEBUG
#include <quickfix/FileLog.h>
#endif
#include <quickfix/fix44/NewOrderSingle.h>
#include <quickfix/fix44/ExecutionReport.h>
#include <quickfix/fix44/OrderCancelRequest.h>
#include <quickfix/fix44/OrderCancelReject.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <unistd.h>

struct Order
{
  std::string orderId;
  std::string clOrdId;
  std::string client;

  std::string symbol;
  char side;
  int quantity;
  double price;
};

struct OrderLocation
{
  std::string symbol;
  char side;
  double price;

  std::list<Order>::iterator it;
};

using PriceLevel = std::list<Order>;
using SideBook = std::map<double, PriceLevel>;
using SymbolBook = std::map<char, SideBook>;
std::map<std::string, SymbolBook> book;

std::unordered_map<std::string, Order> ordersById;           // orderId -> Order
std::unordered_map<std::string, std::string> clOrdToOrderId; // client|clOrdId -> orderId
std::unordered_map<std::string, OrderLocation> orderLocation;
std::unordered_map<std::string, std::unordered_set<std::string>> sessionToOrders;

std::atomic<uint64_t> nextOrderId{1};
std::string genOrderId()
{
  return std::to_string(nextOrderId++);
}

std::atomic<uint64_t> nextExecId{1};
std::string genExecId()
{
  return std::to_string(nextExecId++);
}

bool validate(const Order &o, FIX::OrdRejReason &reason, std::string &err)
{
  if (o.symbol != "PETR4" && o.symbol != "VALE3")
  {
    reason = FIX::OrdRejReason_UNKNOWN_SYMBOL;
    err = "Invalid symbol";
    return false;
  }

  if (o.side != FIX::Side_BUY && o.side != FIX::Side_SELL)
  {
    reason = FIX::OrdRejReason_OTHER;
    err = "Invalid side";
    return false;
  }

  if (o.quantity <= 0 || o.quantity >= 100000)
  {
    reason = FIX::OrdRejReason_INCORRECT_QUANTITY;
    err = "Invalid quantity";
    return false;
  }

  if (o.price <= 0 || o.price >= 1000)
  {
    reason = FIX::OrdRejReason_OTHER;
    err = "Invalid price";
    return false;
  }

  double cents = o.price * 100;
  if (std::abs(std::round(cents) - cents) > 1e-6)
  {
    reason = FIX::OrdRejReason_OTHER;
    err = "Price not multiple of 0.01";
    return false;
  }

  return true;
}

std::string buildSnapshot()
{
  std::ostringstream out;
  bool hasAny = false;

  for (auto &sym : book)
  {
    bool hasSymbol = false;
    std::ostringstream symOut;

    for (auto &side : sym.second)
    {
      bool hasSide = false;
      std::ostringstream sideOut;

      for (auto &price : side.second)
      {
        if (price.second.empty())
          continue;

        if (!hasSide)
        {
          sideOut << "  Side: "
                  << (side.first == FIX::Side_BUY ? "BUY" : "SELL")
                  << "\n";
          hasSide = true;
        }

        sideOut << "    Price: " << price.first << "\n";

        for (auto &o : price.second)
        {
          sideOut << "      Qty: " << o.quantity
                  << " Price: " << o.price << "\n";
        }
      }

      if (hasSide)
      {
        if (!hasSymbol)
        {
          symOut << "Symbol: " << sym.first << "\n";
          hasSymbol = true;
        }

        symOut << sideOut.str();
      }
    }

    if (hasSymbol)
    {
      out << symOut.str();
      hasAny = true;
    }
  }

  return hasAny ? out.str() : "EMPTY\n";
}

void snapshotServer()
{
  int fd = socket(AF_INET, SOCK_STREAM, 0);

  int opt = 1;
  setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));

  sockaddr_in addr{};
  addr.sin_family = AF_INET;
  addr.sin_port = htons(6000);
  addr.sin_addr.s_addr = INADDR_ANY;

  bind(fd, (sockaddr *)&addr, sizeof(addr));
  listen(fd, 16);

  while (true)
  {
    int c = accept(fd, nullptr, nullptr);
    std::string snap = buildSnapshot();
    send(c, snap.c_str(), snap.size(), 0);
    close(c);
  }
}

class FixServer : public FIX::Application, public FIX::MessageCracker
{
public:
  /// Notification of a session begin created
  void onCreate(const FIX::SessionID &) override {}

  /// Notification of a session successfully logging on
  void onLogon(const FIX::SessionID &id) override
  {
    std::cout << "[SERVER] " << id.getTargetCompID().getValue() << " Logon" << std::endl;
  }

  /// Notification of admin message being sent to target
  void toAdmin(FIX::Message &, const FIX::SessionID &) override {}

  /// Notification of app message being sent to target
  void toApp(FIX::Message &, const FIX::SessionID &) throw(FIX::DoNotSend) override {}

  /// Notification of admin message being received from target
  void fromAdmin(const FIX::Message &, const FIX::SessionID &) throw(FIX::FieldNotFound, FIX::IncorrectDataFormat,
                                                                     FIX::IncorrectTagValue, FIX::RejectLogon) override {}

  /// Notification of app message being received from target
  void fromApp(const FIX::Message &msg, const FIX::SessionID &id) throw(FIX::FieldNotFound, FIX::IncorrectDataFormat,
                                                                        FIX::IncorrectTagValue, FIX::UnsupportedMessageType) override
  {
    crack(msg, id);
  }

  /// Notification of a session logging off or disconnecting
  void onLogout(const FIX::SessionID &id) override
  {
    std::string client = id.getTargetCompID().getValue();

    if (!sessionToOrders.count(client))
      return;

    for (const auto &oid : sessionToOrders[client])
    {
      auto locIt = orderLocation.find(oid);
      if (locIt != orderLocation.end())
      {
        auto &loc = locIt->second;
        auto &priceLevel = book[loc.symbol][loc.side][loc.price];

        priceLevel.erase(loc.it);

        if (priceLevel.empty())
          book[loc.symbol][loc.side].erase(loc.price);

        orderLocation.erase(locIt);
      }

      auto it = ordersById.find(oid);
      if (it != ordersById.end())
      {
        std::string key = client + "|" + it->second.clOrdId;
        clOrdToOrderId.erase(key);
        ordersById.erase(it);
      }
    }

    sessionToOrders.erase(client);

    std::cout << "[SERVER] " << id.getTargetCompID().getValue() << " Logout" << std::endl;
  }

  void onMessage(const FIX44::NewOrderSingle &msg, const FIX::SessionID &id)
  {
    FIX::ClOrdID clOrdId;
    FIX::Symbol symbol;
    FIX::Side side;
    FIX::OrderQty qty;
    FIX::Price price;

    msg.get(clOrdId);
    msg.get(symbol);
    msg.get(side);
    msg.get(qty);
    msg.get(price);

    std::string client = id.getTargetCompID().getValue();
    std::string key = client + "|" + clOrdId.getValue();

    FIX::OrdRejReason reason;
    std::string err;

    Order o;
    o.clOrdId = clOrdId.getValue();
    o.symbol = symbol.getValue();
    o.side = side.getValue();
    o.quantity = qty.getValue();
    o.price = price.getValue();
    o.client = client;

    if (clOrdToOrderId.count(key))
    {
      reason = FIX::OrdRejReason_DUPLICATE_ORDER;
      err = "Duplicate order";
    }

    bool valid = err.empty() && validate(o, reason, err);

    if (valid)
    {
      o.orderId = genOrderId();

      auto &priceLevel = book[o.symbol][o.side][o.price];
      priceLevel.emplace_back(o);

      auto it = std::prev(priceLevel.end());

      orderLocation[o.orderId] = {
          o.symbol,
          o.side,
          o.price,
          it};

      ordersById[o.orderId] = o;
      clOrdToOrderId[key] = o.orderId;
      sessionToOrders[o.client].insert(o.orderId);
    }

    std::string execId = genExecId();

    FIX44::ExecutionReport rep(
        FIX::OrderID(valid ? o.orderId : "NONE"),
        FIX::ExecID(execId),
        valid ? FIX::ExecType_NEW : FIX::ExecType_REJECTED,
        valid ? FIX::OrdStatus_NEW : FIX::OrdStatus_REJECTED,
        side,
        FIX::LeavesQty(valid ? qty.getValue() : 0),
        FIX::CumQty(0),
        FIX::AvgPx(0));

    rep.set(clOrdId);
    rep.set(symbol);
    rep.set(qty);
    rep.set(price);
    rep.set(FIX::TransactTime());

    if (!valid)
    {
      rep.set(FIX::Text(err));
      rep.set(FIX::OrdRejReason(reason));
    }

    FIX::Session::sendToTarget(rep, id);
  }

  void onMessage(const FIX44::OrderCancelRequest &msg, const FIX::SessionID &id)
  {
    FIX::OrigClOrdID origClOrdId;
    FIX::ClOrdID clOrdId;

    msg.get(origClOrdId);
    msg.get(clOrdId);

    std::string client = id.getTargetCompID().getValue();
    std::string key = client + "|" + origClOrdId.getValue();

    auto it = clOrdToOrderId.find(key);

    if (it == clOrdToOrderId.end())
    {
      FIX44::OrderCancelReject rej;
      rej.set(FIX::OrderID("NONE"));
      rej.set(clOrdId);
      rej.set(origClOrdId);
      rej.set(FIX::OrdStatus(FIX::OrdStatus_REJECTED));
      rej.set(FIX::CxlRejResponseTo(FIX::CxlRejResponseTo_ORDER_CANCEL_REQUEST));
      rej.set(FIX::CxlRejReason(FIX::CxlRejReason_UNKNOWN_ORDER));
      rej.set(FIX::Text("Order not found"));
      rej.set(FIX::TransactTime());

      FIX::Session::sendToTarget(rej, id);
      return;
    }

    std::string oid = it->second;
    auto ordIt = ordersById.find(oid);
    Order o = ordIt->second;

    auto locIt = orderLocation.find(oid);
    if (locIt != orderLocation.end())
    {
      auto &loc = locIt->second;
      auto &priceLevel = book[loc.symbol][loc.side][loc.price];
      priceLevel.erase(loc.it);
      if (priceLevel.empty())
        book[loc.symbol][loc.side].erase(loc.price);
      orderLocation.erase(locIt);
    }

    sessionToOrders[o.client].erase(oid);
    ordersById.erase(ordIt);
    clOrdToOrderId.erase(it);

    FIX44::ExecutionReport rep(
        FIX::OrderID(oid),
        FIX::ExecID(genExecId()),
        FIX::ExecType(FIX::ExecType_CANCELED),
        FIX::OrdStatus(FIX::OrdStatus_CANCELED),
        FIX::Side(o.side),
        FIX::LeavesQty(0),
        FIX::CumQty(0),
        FIX::AvgPx(0));

    rep.set(clOrdId);
    rep.set(origClOrdId);
    rep.set(FIX::Symbol(o.symbol));
    rep.set(FIX::OrderQty(o.quantity));
    rep.set(FIX::Price(o.price));
    rep.set(FIX::TransactTime());

    FIX::Session::sendToTarget(rep, id);
  }
};

int main()
{
  FIX::SessionSettings settings("conf/acceptor.cfg");

  FixServer app;

  FIX::MemoryStoreFactory storeFactory;
#ifdef DEBUG
  FIX::FileLogFactory logFactory(settings);
  FIX::SocketAcceptor acceptor(app, storeFactory, settings, logFactory);
#else
  FIX::SocketAcceptor acceptor(app, storeFactory, settings);
#endif

  acceptor.start();
  std::cout << "[SERVER] Running on port 5001..." << std::endl;

  std::thread(snapshotServer).detach();

  std::atomic<bool> running{true};
  while (running)
    std::this_thread::sleep_for(std::chrono::seconds(1));

  acceptor.stop();
}