
package org.example.service

import java.sql.SQLException
import org.example.model.{Trade, TradeResponse}
import org.example.repository.TradeRepository

object TradeService {

  // Process one trade individually.
  // Used as a fallback if batch insertion fails.
  def processTrade(trade: Trade): TradeResponse = {

    TradeValidator.validate(trade) match {

      case Right(validTrade) =>
        try {
          val result = TradeRepository.insertTrade(validTrade)

          if (result == 1) {
            TradeResponse(
              trade.tradeId,
              "SUCCESS",
              "Trade inserted successfully"
            )
          } else {
            TradeResponse(
              trade.tradeId,
              "FAILED",
              "Trade insertion failed"
            )
          }

        } catch {
          case e: SQLException
            if e.getErrorCode == 2627 || e.getErrorCode == 2601 =>
            TradeResponse(
              trade.tradeId,
              "DUPLICATE",
              "Trade ID already exists"
            )

          case e: SQLException =>
            e.printStackTrace()
            TradeResponse(
              trade.tradeId,
              "FAILED",
              "Database error occurred"
            )
        }

      case Left(errorMessage) =>
        TradeResponse(
          trade.tradeId,
          "REJECTED",
          errorMessage
        )
    }
  }

  // Process multiple trades using batch insertion.
  def processTradesBatch(trades: List[Trade]): List[TradeResponse] = {

    val validationResults = trades.map { trade =>
      trade -> TradeValidator.validate(trade)
    }

    val validTrades = validationResults.collect {
      case (_, Right(validTrade)) => validTrade
    }

    val invalidResponses = validationResults.collect {
      case (trade, Left(errorMessage)) =>
        TradeResponse(trade.tradeId, "REJECTED", errorMessage)
    }

    val duplicateIds =
      TradeRepository.findExistingTradeIds(validTrades.map(_.tradeId))

    val duplicateResponses = validTrades.collect {
      case trade if duplicateIds.contains(trade.tradeId) =>
        TradeResponse(trade.tradeId, "DUPLICATE", "Trade ID already exists")
    }

    val newTrades = validTrades.filterNot { trade =>
      duplicateIds.contains(trade.tradeId)
    }

    val successResponses =
      if (newTrades.isEmpty) {
        List.empty[TradeResponse]
      } else {
        val results = TradeRepository.insertTradesBatch(newTrades)

        newTrades.zip(results).map {
          case (trade, result) =>
            if (result == 1 || result == java.sql.Statement.SUCCESS_NO_INFO) {
              TradeResponse(trade.tradeId, "SUCCESS", "Trade inserted successfully")
            } else {
              TradeResponse(trade.tradeId, "FAILED", "Trade insertion failed")
            }
        }
      }

    successResponses ++ duplicateResponses ++ invalidResponses
  }
}