package org.example.service

import java.sql.SQLException
import org.example.model.{Trade, TradeResponse}
import org.example.repository.TradeRepository

object TradeService {
  def processTrade(trade: Trade): TradeResponse = {

    val validationResult = TradeValidator.validate(trade)

    validationResult match {

      case Right(validTrade) =>
        try {
          val result = TradeRepository.insertTrade(validTrade)

          if (result == 1) {
            TradeResponse(                             //Creates a response containing the trade ID, status, and message.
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
        } catch {                                          //Handles database errors so that an exception does not simply terminate the processing logic.
          case e: SQLException if                          //Handle duplicate trade
            e.getErrorCode == 2627 || e.getErrorCode == 2601 =>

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

      case Left(errorMessage) =>             //Handle invalid trade - Creates a REJECTED response without attempting database insertion.
        TradeResponse(
          trade.tradeId,
          "REJECTED",
          errorMessage
        )
    }
  }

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

    // Find IDs that already exist in the database
    val existingIds =
      TradeRepository.findExistingTradeIds(
        validTrades.map(_.tradeId).distinct
      )

    val seenIds = scala.collection.mutable.Set.empty[String]
    seenIds ++= existingIds

    val newTrades = scala.collection.mutable.ListBuffer.empty[Trade]
    val duplicateResponses = scala.collection.mutable.ListBuffer.empty[TradeResponse]

    // Identify existing and repeated IDs
    validTrades.foreach { trade =>

      if (seenIds.add(trade.tradeId)) {
        newTrades += trade
      } else {
        duplicateResponses += TradeResponse(
          trade.tradeId,
          "DUPLICATE",
          "Trade ID already exists"
        )
      }
    }

    // Insert only new trades
    val successResponses =
      if (newTrades.isEmpty) {
        List.empty[TradeResponse]
      } else {
        try {

          val results =
            TradeRepository.insertTradesBatch(newTrades.toList)

          newTrades.zip(results).map {
            case (trade, result) =>

              if (
                result == 1 ||
                  result == java.sql.Statement.SUCCESS_NO_INFO
              ) {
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
          }.toList

        } catch {
          case e: SQLException =>

            println("Unexpected batch insertion error: " + e.getMessage)

            newTrades.toList.map(processTrade)
        }
      }

    successResponses ++ duplicateResponses.toList ++ invalidResponses
  }

}