package org.example

import org.example.json.TradeJson
import org.example.messaging.TradePublisher

object TradeCsvPublisher {

  def main(args: Array[String]): Unit = {

    // Read all trades from CSV
    val trades = TradeCsvReader.readTrades("trades.csv")

    println("Total trades loaded: " + trades.size)

    // Convert Trade objects into JSON
    val jsonMessages = trades.iterator.map { trade =>
      TradeJson.toJson(trade)
    }

    // Publish all JSON messages to AMPS
    TradePublisher.publishMessages("trade-input", jsonMessages)
  }
}
