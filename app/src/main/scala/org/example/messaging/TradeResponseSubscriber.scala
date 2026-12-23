
package org.example.messaging

import com.crankuptheamps.client.Client
import com.fasterxml.jackson.databind.ObjectMapper

object TradeResponseSubscriber {

  def main(args: Array[String]): Unit = {

    val client = new Client("TradeResponseSubscriber")
    val mapper = new ObjectMapper()

    var totalResponses = 0
    var successCount = 0
    var rejectedCount = 0
    var failedCount = 0
    var duplicateCount = 0

    val expectedResponses = 100000

    try {
      client.connect("tcp://localhost:9007/amps/json")
      client.logon()

      println("Response Subscriber connected!")
      println("Waiting for responses on trade-responses topic")

      val stream = client.subscribe("trade-responses")

      try {
        stream.forEach { message =>

          val json = message.getData
          val response = mapper.readTree(json)

          val status = response.get("status").asText()

          totalResponses += 1

          status match {
            case "SUCCESS" =>
              successCount += 1

            case "REJECTED" =>
              rejectedCount += 1

            case "FAILED" =>
              failedCount += 1

            case "DUPLICATE" =>
              duplicateCount += 1

            case _ =>
              println("Unknown response: " + json)
          }

          if (totalResponses % 1000 == 0) {
            println(s"Responses received: $totalResponses")
          }

          if (totalResponses >= expectedResponses) {
            println("All expected responses received.")
            stream.close()
          }
        }

      } finally {
        stream.close()
      }

    } finally {
      client.close()

      println("\n========== RESPONSE SUMMARY ==========")
      println(s"Total responses: $totalResponses")
      println(s"SUCCESS: $successCount")
      println(s"REJECTED: $rejectedCount")
      println(s"FAILED: $failedCount")
      println(s"DUPLICATE: $duplicateCount")
      println("======================================")
    }
  }
}