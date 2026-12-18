
package org.example

import org.example.model.Trade
import scala.io.Source

object TradeCsvReader {

  def readTrades(filePath: String): List[Trade] = {
    val source = Source.fromFile(filePath)

    try {
      source.getLines()
        .drop(1) // Skip CSV header
        .filter(_.trim.nonEmpty) // Ignore empty lines
        .map { line =>
          val columns = line.split(",", -1)

          require(columns.length == 6, s"Invalid CSV row: $line")

          Trade(
            columns(0).trim,
            columns(1).trim,
            columns(2).trim.toInt,
            columns(3).trim.toDouble,
            columns(4).trim,
            columns(5).trim
          )
        }
        .toList

    } finally {
      source.close()
    }
  }

  def main(args: Array[String]): Unit = {
    val trades = readTrades("trades.csv")

    println("Total trades read: " + trades.size)
    println("First trade: " + trades.head)
    println("Last trade: " + trades.last)
  }
}