package org.example.messaging

import com.crankuptheamps.client.Client
import org.example.json.TradeJson
import org.example.service.TradeService
import org.example.model.Trade

import scala.collection.mutable.ArrayBuffer
import java.util.concurrent.{Executors, TimeUnit}
import scala.util.control.NonFatal

object TradeSubscriber {
  def main(args: Array[String]): Unit = {

    val client = new Client("TradeProcessingSubscriber")

    try {
      client.connect("tcp://localhost:9007/amps/json")
      client.logon()

      println("Subscriber connected!")
      println("Waiting for trades on topic: trade-input")

      val stream = client.subscribe("trade-input")

      val batchSize = 1000
      val tradeBuffer = ArrayBuffer.empty[Trade]
      val lock = new Object

      TradePublisher.withPublisher { publish =>

        def flushBatch(): Unit = lock.synchronized {

          if (tradeBuffer.nonEmpty) {

            val trades = tradeBuffer.toList

            try {
              val responses = TradeService.processTradesBatch(trades)

              responses.foreach { response =>
                val responseJson =
                  TradeJson.responseToJson(response)

                publish("trade-responses", responseJson)
              }

              // Clear only after successful processing
              // and response publishing.
              tradeBuffer.clear()

              println(s"Batch processed: ${trades.size} trades")

            } catch {
              case NonFatal(e) =>
                println("Batch processing error: " + e.getMessage)
                println("Batch retained for retry.")
            }
          }
        }

        val scheduler =
          Executors.newSingleThreadScheduledExecutor()

        scheduler.scheduleAtFixedRate(
          new Runnable {
            override def run(): Unit = {
              try {
                flushBatch()
              } catch {
                case NonFatal(e) =>
                  println("Scheduled batch processing error: " + e.getMessage)
              }
            }
          },
          2,
          2,
          TimeUnit.SECONDS
        )

        try {
          stream.forEach { message =>

            val trade = TradeJson.fromJson(message.getData)

            val shouldFlush = lock.synchronized {
              tradeBuffer += trade
              tradeBuffer.size >= batchSize
            }

            if (shouldFlush) {
              flushBatch()
            }
          }

        } finally {
          scheduler.shutdownNow()
          flushBatch()
          stream.close()
        }
      }

    } finally {
      client.close()
    }
  }
}