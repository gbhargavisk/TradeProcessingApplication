package org.example.messaging

import com.crankuptheamps.client.Client

object TradePublisher {

  //Opens one AMPS connection and lets the caller publish multiple messages through it.
  def withPublisher(publishAction: ((String, String) => Unit) => Unit): Unit = {
    val client = new Client("TradeResponsePublisher")

    try {
      client.connect("tcp://localhost:9007/amps/json")
      client.logon()

      val publish: (String, String) => Unit =
        (topic, message) => client.publish(topic, message)

      publishAction(publish)

    } finally {
      client.close()
    }
  }

  //Publishes multiple messages and measures publishing time.
  def publishMessages(topic: String, messages: Iterator[String]): Unit = {

    val client = new Client("TradeProcessingPublisher")

    try {
      client.connect("tcp://localhost:9007/amps/json")
      client.logon()

      // Start timer
      val startTime = System.nanoTime()

      var count = 0

      messages.foreach { message =>
        client.publish(topic, message)
        count += 1
      }

      // Stop timer
      val endTime = System.nanoTime()

      val timeInSeconds = (endTime - startTime) / 1_000_000_000.0

      println(s"Total messages published: $count")
      println(f"Publishing time: $timeInSeconds%.3f seconds")

    } finally {
      client.close()
    }
  }

  //Publishes one individual message.
  def publishMessage(topic: String, message: String): Unit = { //not needed but it can still be useful for testing a single trade. Keep it.

    val client = new Client("TradeProcessingPublisher")

    try {
      client.connect("tcp://localhost:9007/amps/json")
      client.logon()
      client.publish(topic, message)

      println("Message published successfully!")

    } finally {
      client.close()
    }
  }
}