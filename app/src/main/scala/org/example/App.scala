package org.example

import org.example.model.Trade
import org.example.json.TradeJson
import org.example.messaging.TradePublisher

object App {

  def main(args: Array[String]): Unit = {

    val trades = List(
      Trade("TRD10001", "GOOGL", 50, 175.25, "BUY", "NEW"),
      Trade("TRD10002", "AAPL", 30, 190.50, "SELL", "NEW"),
      Trade("TRD10003", "MSFT", 20, 420.75, "BUY", "NEW"),
      Trade("TRD10004", "JPMG", 20, 420.75, "BUY", "NEW")
    )

    val jsonMessages = trades.iterator.map { trade =>
      TradeJson.toJson(trade)
    }

    TradePublisher.publishMessages("trade-input", jsonMessages)
  }
}
//it reuses a single AMPS connection instead of opening and closing a connection for every trade.